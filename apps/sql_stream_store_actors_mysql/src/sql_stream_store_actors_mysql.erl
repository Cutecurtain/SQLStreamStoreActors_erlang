%%%-------------------------------------------------------------------
%% @doc MySQL cursor adapter.
%%
%% `exec/3` and `exec_script/2` only. No fold, no call into
%% `sql_stream_store`, and no child table. SQL lives in
%% `priv/actor_supervisor_cursor.sql`. This module binds, runs
%% that text, and normalizes driver values.
%%
%% Each call opens its own connection and `mysql:stop/1` in `after`.
%% The connection's database is the scope. The cursor table sits next
%% to `streams`. There is no schema prefix and no store connection.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_mysql).

-behaviour(sql_stream_store_actors_cursor).

-export([start_link/1, exec/3, exec_script/2, format_status/1]).

-define(NAMES, <<"SET NAMES utf8mb4">>).
%% mysql 1.9.1 on MySQL 5.6.51. Spiked. Do not match SQLSTATE 23000:
%% a foreign-key failure is `{1452, <<"23000">>, _}` and must stay an error.
%% A missing streams row is `{ok, 0}`, not this code.
-define(DUP_ENTRY, 1062).

-spec start_link(#{connect := fun(() -> {ok, pid()} | {error, term()})}) ->
    {ok, {cursor, module(), map()}} | {error, bad_options}.
start_link(#{connect := Connect}) when is_function(Connect, 0) ->
    {ok, {cursor, ?MODULE, #{app => ?MODULE, connect => Connect}}};
start_link(_Opts) ->
    {error, bad_options}.

-spec exec(map(), binary(), [sql_stream_store_actors_cursor:param()]) ->
    {ok, sql_stream_store_actors_cursor:rows()}
    | {ok, non_neg_integer()}
    | duplicate
    | {error, term()}.
exec(#{connect := Connect} = State, Sql, Params)
    when is_function(Connect, 0), is_binary(Sql), is_list(Params) ->
    case bind(Params) of
        {ok, Values} ->
            case placeholder_count(Sql) =:= length(Params) of
                true ->
                    with_conn(State, fun(Conn) -> query(Conn, Sql, Values) end);
                false ->
                    {error, bad_bind}
            end;
        {error, _} = Error ->
            Error
    end;
exec(_State, _Sql, _Params) ->
    {error, bad_call}.

-spec exec_script(map(), binary()) -> ok | {error, term()}.
exec_script(#{connect := Connect} = State, Sql)
    when is_function(Connect, 0), is_binary(Sql) ->
    with_conn(State, fun(Conn) ->
        case mysql:query(Conn, Sql) of
            ok ->
                ok;
            {ok, _Columns, _Rows} ->
                ok;
            {ok, Sets} when is_list(Sets) ->
                ok;
            {error, Reason} ->
                {error, Reason}
        end
    end);
exec_script(_State, _Sql) ->
    {error, bad_script}.

%% Sibling `connection_opts/1` does not set a charset. The driver
%% handshake on MySQL >= 5.5.3 asks for utf8mb4, but the connect fun
%% itself does not. `SET NAMES` is idempotent if the caller already did.
with_conn(#{connect := Connect}, Fun) ->
    case Connect() of
        {ok, Conn} when is_pid(Conn) ->
            try
                case mysql:query(Conn, ?NAMES) of
                    ok ->
                        Fun(Conn);
                    {error, Reason} ->
                        {error, Reason}
                end
            catch
                Class:Caught:Stack ->
                    {error, {Class, Caught, Stack}}
            after
                stop_conn(Conn)
            end;
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, {bad_connect, Other}}
    end.

stop_conn(Conn) ->
    try mysql:stop(Conn) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

query(Conn, Sql, Values) ->
    case mysql:query(Conn, Sql, Values) of
        ok ->
            affected(Conn);
        {ok, _Columns, Rows} ->
            {ok, [normalize_cells(Row) || Row <- Rows]};
        {ok, Sets} when is_list(Sets) ->
            {error, {unexpected_result, Sets}};
        {error, Reason} ->
            map_error(Reason)
    end.

affected(Conn) ->
    case mysql:affected_rows(Conn) of
        N when is_integer(N), N >= 0 ->
            {ok, N};
        N ->
            {error, {bad_affected, N}}
    end.

map_error({?DUP_ENTRY, _State, _Msg}) ->
    duplicate;
map_error(Reason) ->
    {error, Reason}.

normalize_cells(Row) ->
    [normalize_cell(Cell) || Cell <- Row].

normalize_cell(null) ->
    null;
normalize_cell(N) when is_integer(N) ->
    N;
normalize_cell(true) ->
    true;
normalize_cell(false) ->
    false;
normalize_cell(Bin) when is_binary(Bin) ->
    case integer_text(Bin) of
        {ok, N} ->
            N;
        error ->
            Bin
    end;
normalize_cell(List) when is_list(List) ->
    normalize_cell(iolist_to_binary(List));
normalize_cell(Cell) ->
    Cell.

%% mysql-otp encodes an integer that fits in 32 bits as TYPE_LONG.
%% On this server a value above 16#7fffffff then does not survive into
%% a signed BIGINT. Decimal text is not a 32-bit bind. The statement
%% casts it with CAST(? AS SIGNED), which is a signed bigint.
bind(Params) ->
    bind(Params, []).

bind([], Acc) ->
    {ok, lists:reverse(Acc)};
bind([{text, Bin} | Rest], Acc) when is_binary(Bin) ->
    bind(Rest, [Bin | Acc]);
bind([{int, N} | Rest], Acc) when is_integer(N) ->
    bind(Rest, [integer_to_binary(N) | Acc]);
bind([_Other | _], _Acc) ->
    {error, bad_param}.

integer_text(Bin) ->
    try
        {ok, binary_to_integer(Bin)}
    catch
        error:badarg ->
            error
    end.

%% A `?` in a `--` comment is not a marker.
placeholder_count(Sql) ->
    length(binary:matches(strip_comments(Sql), <<"?">>)).

strip_comments(Sql) ->
    Lines = binary:split(Sql, <<"\n">>, [global]),
    iolist_to_binary([strip_line(Line) || Line <- Lines]).

strip_line(Line) ->
    case binary:match(Line, <<"--">>) of
        nomatch ->
            <<Line/binary, "\n">>;
        {Pos, _} ->
            <<(binary:part(Line, 0, Pos))/binary, "\n">>
    end.

%% The adapter is not a process, so OTP never calls this. A caller
%% that prints a cursor state can use it: `connect` can close over a
%% password. Actor and tree `format_status` already hide the runtime
%% map, including the cursor.
-spec format_status(map()) -> map().
format_status(Status) when is_map(Status) ->
    maps:map(fun mask_status_field/2, Status).

mask_status_field(state, State) ->
    mask_connect(State);
mask_status_field(connect, _Connect) ->
    masked;
mask_status_field(_Key, Value) ->
    Value.

mask_connect(State) when is_map(State) ->
    case maps:is_key(connect, State) of
        true ->
            State#{connect => masked};
        false ->
            State
    end;
mask_connect(_State) ->
    masked.

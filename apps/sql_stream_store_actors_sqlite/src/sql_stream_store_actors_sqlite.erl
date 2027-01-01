%%%-------------------------------------------------------------------
%% @doc SQLite cursor adapter.
%%
%% `start_link/1` takes `#{connect => Fun}`. There is no schema key.
%% The fun opens a connection. Each call connects, runs, and closes.
%% It does not take the store connection. Two processes on one esqlite
%% connection is undefined.
%%
%% `esqlite3` is a remote call. A missing driver fails here, not when
%% `sql_stream_store_actors` compiles. `{int, N}` is bound as a bare
%% integer so esqlite uses `bind_int64`. Its `{int, _}` path is 32-bit.
%% Numbered `?1` `?2` `?3` are the bind order. esqlite binds each
%% numbered parameter once, by index, even when the SQL mentions them
%% out of appearance order. Do not reorder the parameter list.
%%
%% `SQLITE_CONSTRAINT` is primary result code 19. Extended codes keep
%% that in the low 8 bits. On `insert_cursor` that is the atom
%% `duplicate`. A missing table is not that code.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_sqlite).

-behaviour(sql_stream_store_actors_cursor).

-export([start_link/1, exec/3, exec_script/2, format_status/1]).

-define(SQLITE_CONSTRAINT, 19).

-spec start_link(#{connect := fun(() -> {ok, term()} | {error, term()})}) ->
    {ok, {cursor, module(), map()}} | {error, bad_options}.
start_link(#{connect := Fun}) when is_function(Fun, 0) ->
    {ok, {cursor, ?MODULE, #{
        app => sql_stream_store_actors_sqlite,
        connect => Fun
    }}};
start_link(_Other) ->
    {error, bad_options}.

-spec exec(map(), binary(), [sql_stream_store_actors_cursor:param()]) ->
    {ok, sql_stream_store_actors_cursor:rows()} |
    {ok, non_neg_integer()} |
    duplicate |
    {error, term()}.
exec(State, Sql, Params) when is_binary(Sql), is_list(Params) ->
    with_conn(State, fun(Conn) ->
        run(Conn, Sql, Params)
    end);
exec(_State, _Sql, _Params) ->
    {error, bad_args}.

-spec exec_script(map(), binary()) -> ok | {error, term()}.
exec_script(State, Sql) when is_binary(Sql) ->
    with_conn(State, fun(Conn) ->
        esqlite3:exec(Conn, Sql)
    end);
exec_script(_State, _Sql) ->
    {error, bad_args}.

with_conn(#{connect := Fun}, Body) when is_function(Fun, 0), is_function(Body, 1) ->
    case Fun() of
        {ok, Conn} ->
            try
                case esqlite3:exec(Conn, <<"PRAGMA foreign_keys = ON">>) of
                    ok ->
                        Body(Conn);
                    {error, _} = Error ->
                        Error
                end
            after
                _ = esqlite3:close(Conn)
            end;
        {error, _} = Error ->
            Error;
        _Other ->
            {error, unexpected_connect}
    end;
with_conn(_State, _Body) ->
    {error, bad_args}.

run(Conn, Sql, Params) ->
    case bind_params(Params) of
        {ok, Bound} ->
            run_bound(Conn, Sql, Bound);
        {error, _} = Error ->
            Error
    end.

run_bound(Conn, Sql, Bound) ->
    case esqlite3:q(Conn, Sql, Bound) of
        Rows when is_list(Rows) ->
            statement_result(Conn, Sql, Rows);
        {error, Reason} ->
            map_error(Sql, Reason);
        Other ->
            {error, {unexpected_sqlite, Other}}
    end.

%% `{int, N}` would be `bind_int`. A bare integer is `bind_int64`.
%% Index 1 is `?1`, even if that token is not the first placeholder.
bind_params(Params) ->
    bind_params(Params, []).

bind_params([], Acc) ->
    {ok, lists:reverse(Acc)};
bind_params([Param | Rest], Acc) ->
    case bind_param(Param) of
        {ok, Bound} ->
            bind_params(Rest, [Bound | Acc]);
        {error, _} = Error ->
            Error
    end.

bind_param({text, Bin}) when is_binary(Bin) ->
    {ok, {text, Bin}};
bind_param({int, N}) when is_integer(N) ->
    {ok, N};
bind_param(_Other) ->
    {error, bad_param}.

statement_result(Conn, Sql, Rows) ->
    case kind(Sql) of
        read ->
            {ok, [convert_row(Row) || Row <- Rows]};
        Kind when Kind =:= write; Kind =:= insert ->
            case esqlite3:changes(Conn) of
                N when is_integer(N), N >= 0 ->
                    {ok, N};
                Other ->
                    {error, {changes, Other}}
            end
    end.

%% Insert is the only op that turns a constraint into `duplicate`.
%% Update still returns `{ok, N}`. A missing table stays `{error, _}`.
map_error(Sql, Code) when is_integer(Code) ->
    case kind(Sql) =:= insert andalso (Code band 16#FF) =:= ?SQLITE_CONSTRAINT of
        true ->
            duplicate;
        false ->
            {error, Code}
    end;
map_error(_Sql, Reason) ->
    {error, Reason}.

kind(Sql) ->
    case first_word(Sql) of
        <<"insert">> ->
            insert;
        <<"update">> ->
            write;
        <<"delete">> ->
            write;
        _ ->
            read
    end.

first_word(Sql) ->
    word(string:trim(Sql, leading), <<>>).

word(<<C, Rest/binary>>, Acc) when
    (C >= $A andalso C =< $Z) orelse (C >= $a andalso C =< $z)
->
    word(Rest, <<Acc/binary, C>>);
word(_, Acc) ->
    string:lowercase(Acc).

convert_row(Row) when is_list(Row) ->
    [convert_cell(Cell) || Cell <- Row].

%% esqlite returns SQL NULL as `undefined`. The machine wants `null`.
convert_cell(undefined) ->
    null;
convert_cell(Cell) ->
    Cell.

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

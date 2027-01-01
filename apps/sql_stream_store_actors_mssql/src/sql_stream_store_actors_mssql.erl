%%%-------------------------------------------------------------------
%% @doc SQL Server cursor adapter. Connect, bind, normalize, batch split.
%%
%% Does not fold, does not call `sql_stream_store`, and does not decide
%% who starts. SQL lives in `priv/actor_supervisor_cursor.sql`. This
%% application does not start `odbc`.
%%
%% OTP `odbc` has no `sql_bigint` parameter. `fix_params/1` function-clauses
%% on that atom, and `sql_integer` is `SQL_C_SLONG`, which rejects a value
%% above `16#7fffffff`. `{sql_numeric, 19, 0}` is bound as character data
%% (precision above 15) and is the bigint this driver accepts. The SQL
%% casts the version to `INT`. `BIGINT` cells come back as decimal text.
%% This module turns them into integers.
%%
%% Driver 18, with the store's connect options, does not return SQLSTATE
%% 23000 for a primary-key clash. The spiked tuple is
%% `{"01000", 3621, Message}` and the message still contains
%% `Violation of PRIMARY KEY constraint` and `duplicate key`. 2627 and
%% 2601 are mapped as well. A foreign-key failure is not `duplicate`.
%% A missing `Streams` row is `{ok, 0}`, not `duplicate`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_mssql).

-behaviour(sql_stream_store_actors_cursor).

%% OTP 29 deprecates odbc. Suppress only the functions this module calls.
-compile({nowarn_deprecated_function, [
    {odbc, sql_query, 3},
    {odbc, param_query, 4},
    {odbc, disconnect, 1}
]}).

-export([start_link/1, exec/3, exec_script/2, format_status/1]).

-define(TIMEOUT, 30000).

-spec start_link(map()) -> {ok, {cursor, module(), map()}} | {error, term()}.
start_link(#{connect := Connect} = Opts) when is_function(Connect, 0) ->
    case schema_of(Opts) of
        {ok, Schema} ->
            {ok, {cursor, ?MODULE, #{
                app => ?MODULE,
                schema => Schema,
                connect => Connect
            }}};
        {error, _} = Error ->
            Error
    end;
start_link(_Opts) ->
    {error, bad_options}.

schema_of(#{schema := Schema}) when is_binary(Schema) ->
    {ok, Schema};
schema_of(#{schema := Schema}) ->
    {error, {invalid_schema, Schema}};
schema_of(_Opts) ->
    {ok, <<"dbo">>}.

-spec exec(map(), binary(), [sql_stream_store_actors_cursor:param()]) ->
    {ok, sql_stream_store_actors_cursor:rows()} |
    {ok, non_neg_integer()} |
    duplicate |
    {error, term()}.
exec(State, Sql, Params) when is_binary(Sql), is_list(Params) ->
    case with_connection(State, fun(Conn) ->
        run_exec(Conn, Sql, Params)
    end) of
        {error, Reason} = Error ->
            %% A parameterized statement on a fresh connection can return
            %% a garbage SQLSTATE and "No SQL-driver information
            %% available." The statement did not run. Retry once with
            %% literals. Do not hide any other error.
            case driver_info_missing(Reason) of
                true ->
                    with_connection(State, fun(Conn) ->
                        run_literal(Conn, Sql, Params)
                    end);
                false ->
                    Error
            end;
        Other ->
            Other
    end;
exec(_State, _Sql, _Params) ->
    {error, bad_args}.

-spec exec_script(map(), binary()) -> ok | {error, term()}.
exec_script(State, Sql) when is_binary(Sql) ->
    with_connection(State, fun(Conn) ->
        run_batches(Conn, split_go(Sql))
    end);
exec_script(_State, _Sql) ->
    {error, bad_args}.

%% The container returns `{ok, Pid, String}`. The contract's connect
%% fun returns `{ok, Ref}`. Accept both. A failed disconnect must not
%% replace the query result, so it cannot throw out of `after`.
with_connection(State, Fun) ->
    case connect(State) of
        {ok, Conn} ->
            try
                Fun(Conn)
            after
                disconnect(Conn)
            end;
        {error, _} = Error ->
            Error
    end.

connect(#{connect := Connect}) ->
    case Connect() of
        {ok, Conn} when is_pid(Conn) ->
            {ok, Conn};
        {ok, Conn, _String} when is_pid(Conn) ->
            {ok, Conn};
        {error, _} = Error ->
            Error;
        Other ->
            {error, {bad_connect, Other}}
    end;
connect(_) ->
    {error, missing_connect}.

disconnect(Conn) ->
    try odbc:disconnect(Conn) of
        ok ->
            ok;
        {error, _} ->
            ok
    catch
        _:_ ->
            ok
    end.

run_literal(Conn, Sql, Params) ->
    case literal_sql(Sql, Params) of
        {ok, Literal} ->
            query_result(Literal, Params, odbc:sql_query(Conn, binary_to_list(Literal), ?TIMEOUT));
        {error, _} = Error ->
            Error
    end.

literal_sql(Sql, []) ->
    case binary:match(Sql, <<"?">>) of
        nomatch ->
            {ok, Sql};
        _ ->
            {error, {missing_param, Sql}}
    end;
literal_sql(Sql, [Param | Rest]) ->
    case binary:match(Sql, <<"?">>) of
        {Pos, 1} ->
            case param_literal(Param) of
                {ok, Lit} ->
                    Before = binary:part(Sql, 0, Pos),
                    After = binary:part(Sql, Pos + 1, byte_size(Sql) - Pos - 1),
                    literal_sql(<<Before/binary, Lit/binary, After/binary>>, Rest);
                {error, _} = Error ->
                    Error
            end;
        nomatch ->
            {error, {missing_marker, Sql}}
    end.

%% NCHAR() avoids quoting and a client code page. Integers are not
%% attacker-controlled text.
param_literal({text, Bin}) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin) of
        Chars when is_list(Chars) ->
            {ok, nchar_expr(Chars)};
        Error ->
            {error, {bad_text, Error}}
    end;
param_literal({int, N}) when is_integer(N) ->
    {ok, integer_to_binary(N)};
param_literal(_Other) ->
    {error, bad_param}.

nchar_expr([]) ->
    <<"N''">>;
nchar_expr(Chars) ->
    iolist_to_binary(lists:join("+", [["NCHAR(", integer_to_list(C), ")"] || C <- Chars])).

driver_info_missing(Reason) ->
    contains(error_text(message_of(Reason)), "No SQL-driver information available").

run_exec(Conn, Sql, []) ->
    query_result(Sql, [], odbc:sql_query(Conn, binary_to_list(Sql), ?TIMEOUT));
run_exec(Conn, Sql, Params) ->
    case odbc_params(Params) of
        {ok, Odbc} ->
            query_result(
                Sql,
                Params,
                odbc:param_query(Conn, binary_to_list(Sql), Odbc, ?TIMEOUT)
            );
        {error, _} = Error ->
            Error
    end.

run_batches(_Conn, []) ->
    ok;
run_batches(Conn, [Batch | Rest]) ->
    case script_result(odbc:sql_query(Conn, binary_to_list(Batch), ?TIMEOUT)) of
        ok ->
            run_batches(Conn, Rest);
        {error, _} = Error ->
            Error
    end.

%% A line that is only `GO`. `odbc` does not treat `GO` as a batch
%% separator; the server parses it as an identifier.
split_go(Sql) ->
    split_go(binary:split(Sql, <<"\n">>, [global]), [], []).

split_go([], Current, Batches) ->
    lists:reverse(keep_batch(Current, Batches));
split_go([Line | Rest], Current, Batches) ->
    case string:trim(strip_cr(Line)) of
        <<"GO">> ->
            split_go(Rest, [], keep_batch(Current, Batches));
        _ ->
            split_go(Rest, [Line | Current], Batches)
    end.

keep_batch(RevLines, Batches) ->
    Text = iolist_to_binary(lists:join(<<"\n">>, lists:reverse(RevLines))),
    case string:trim(Text) of
        <<>> ->
            Batches;
        _ ->
            [Text | Batches]
    end.

strip_cr(<<>>) ->
    <<>>;
strip_cr(Line) ->
    case binary:last(Line) of
        $\r ->
            binary:part(Line, 0, byte_size(Line) - 1);
        _ ->
            Line
    end.

odbc_params(Params) ->
    odbc_params(Params, []).

odbc_params([], Acc) ->
    {ok, lists:reverse(Acc)};
odbc_params([Param | Rest], Acc) ->
    case odbc_param(Param) of
        {ok, Odbc} ->
            odbc_params(Rest, [Odbc | Acc]);
        {error, _} = Error ->
            Error
    end.

%% `sql_wlongvarchar` is ntext. SQL Server will not compare that to
%% NVARCHAR (`42000` / `402`). IdOriginal is NVARCHAR.
odbc_param({text, Bin}) when is_binary(Bin) ->
    case unicode:characters_to_binary(Bin, utf8, {utf16, little}) of
        Utf16 when is_binary(Utf16) ->
            {ok, {{sql_wvarchar, max(1, byte_size(Utf16) div 2)}, [Utf16]}};
        Error ->
            {error, {bad_text, Error}}
    end;
odbc_param({int, N}) when is_integer(N) ->
    %% 19 digits covers a signed 64-bit value. Precision above 9 is not
    %% prefixed with the 256 dummy, and precision above 15 is SQL_C_CHAR,
    %% so the value is the decimal text, not a 32-bit integer.
    Digits = integer_to_list(N),
    {ok, {{sql_numeric, 19, 0}, [Digits]}};
odbc_param(_Other) ->
    {error, bad_param}.

query_result(_Sql, _Params, {updated, N}) when is_integer(N), N >= 0 ->
    {ok, N};
query_result(_Sql, _Params, {selected, _Cols, Rows}) ->
    normalize_rows(Rows);
query_result(_Sql, Params, {error, Reason}) ->
    map_error(Reason, Params);
query_result(_Sql, Params, List) when is_list(List) ->
    case first_error(List) of
        {error, Reason} ->
            map_error(Reason, Params);
        ok ->
            case has_selected(List) of
                true ->
                    normalize_rows(selected_rows(List));
                false ->
                    {ok, updated_count(List)}
            end
    end;
query_result(_Sql, _Params, Other) ->
    {error, {unexpected_result, Other}}.

%% CREATE TABLE can return `{error, {"01000", 1945, Warning}}` and the
%% table exists. The same SQLSTATE is returned when `Streams` is missing,
%% with `references invalid table` in the text. Only the warning is success.
script_result({updated, _}) ->
    ok;
script_result({selected, _, _}) ->
    ok;
script_result({error, Reason}) ->
    script_error(Reason);
script_result(List) when is_list(List) ->
    script_results(List);
script_result(Other) ->
    {error, {unexpected_result, Other}}.

script_results([]) ->
    ok;
script_results([Item | Rest]) ->
    case script_result(Item) of
        ok ->
            script_results(Rest);
        {error, _} = Error ->
            Error
    end.

script_error({"01000", _, Message} = Reason) ->
    case failure_text(error_text(Message)) of
        true ->
            {error, Reason};
        false ->
            ok
    end;
script_error(Reason) ->
    {error, Reason}.

map_error(Reason, _Params) ->
    Text = error_text(message_of(Reason)),
    case duplicate_reason(Reason, Text) of
        true ->
            duplicate;
        false ->
            {error, Reason}
    end.

%% 547 is a foreign-key conflict and shares SQLSTATE 23000 with a unique
%% violation. Do not map it to `duplicate`. A missing stream is `{ok, 0}`
%% from the join, not this function.
duplicate_reason({_, Native, _}, _Text) when Native =:= 2627; Native =:= 2601 ->
    true;
duplicate_reason(_, Text) ->
    duplicate_text(Text) andalso not foreign_key_text(Text).

duplicate_text(Text) ->
    contains(Text, "duplicate key") orelse
        contains(Text, "Violation of PRIMARY KEY") orelse
        contains(Text, "Violation of UNIQUE KEY") orelse
        contains(Text, "UNIQUE KEY constraint") orelse
        contains(Text, "unique index").

foreign_key_text(Text) ->
    contains(Text, "FOREIGN KEY") orelse contains(Text, "foreign key").

failure_text(Text) ->
    contains(Text, "references invalid table") orelse
        contains(Text, "Could not create constraint") orelse
        contains(Text, "The statement has been terminated") orelse
        contains(Text, "Invalid object name") orelse
        contains(Text, "See previous errors") orelse
        contains(Text, "Incorrect syntax").

message_of({_State, _Native, Message}) ->
    Message;
message_of(Message) ->
    Message.

first_error([]) ->
    ok;
first_error([{error, Reason} | _]) ->
    {error, Reason};
first_error([_ | Rest]) ->
    first_error(Rest).

has_selected(List) ->
    lists:any(
        fun
            ({selected, _, _}) ->
                true;
            (_) ->
                false
        end,
        List
    ).

selected_rows(List) ->
    lists:append([Rows || {selected, _, Rows} <- List]).

updated_count(List) ->
    lists:foldl(
        fun
            ({updated, N}, Acc) when is_integer(N), N >= 0 ->
                Acc + N;
            (_, Acc) ->
                Acc
        end,
        0,
        List
    ).

normalize_rows(Rows) ->
    normalize_rows(Rows, []).

normalize_rows([], Acc) ->
    {ok, lists:reverse(Acc)};
normalize_rows([Row | Rest], Acc) ->
    case integer_row(cells(Row), []) of
        {ok, Cells} ->
            normalize_rows(Rest, [Cells | Acc]);
        {error, _} = Error ->
            Error
    end.

integer_row([], Acc) ->
    {ok, lists:reverse(Acc)};
integer_row([Cell | Rest], Acc) ->
    case integer_cell(Cell) of
        {error, _} = Error ->
            Error;
        N ->
            integer_row(Rest, [N | Acc])
    end.

%% `BIGINT` is `SQL_C_CHAR` in this port. `INT` is already an integer.
integer_cell(N) when is_integer(N) ->
    N;
integer_cell(Bin) when is_binary(Bin) ->
    integer_text(string:trim(Bin));
integer_cell(List) when is_list(List) ->
    case unicode:characters_to_binary(string:trim(List)) of
        Bin when is_binary(Bin) ->
            integer_text(Bin);
        Error ->
            {error, {bad_int, Error}}
    end;
integer_cell(Other) ->
    {error, {bad_int, Other}}.

integer_text(Text) ->
    case integer_parse(Text) of
        {ok, N} ->
            N;
        error ->
            case unicode:characters_to_binary(Text, {utf16, little}, utf8) of
                Utf8 when is_binary(Utf8) ->
                    case integer_parse(string:trim(Utf8)) of
                        {ok, N} ->
                            N;
                        error ->
                            {error, {bad_int, Text}}
                    end;
                _ ->
                    {error, {bad_int, Text}}
            end
    end.

integer_parse(Text) ->
    try
        {ok, binary_to_integer(Text)}
    catch
        error:badarg ->
            error
    end.

cells(Row) when is_tuple(Row) ->
    tuple_to_list(Row);
cells(Row) when is_list(Row) ->
    Row.

contains(Text, Needle) when is_list(Text) ->
    string:find(Text, Needle) =/= nomatch;
contains(Text, Needle) when is_binary(Text) ->
    string:find(binary_to_list(Text), Needle) =/= nomatch;
contains(_, _) ->
    false.

error_text(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin) of
        List when is_list(List) ->
            List;
        _ ->
            case unicode:characters_to_list(Bin, {utf16, little}) of
                List when is_list(List) ->
                    List;
                _ ->
                    binary_to_list(Bin)
            end
    end;
error_text(List) when is_list(List) ->
    List;
error_text(Other) ->
    lists:flatten(io_lib:format("~p", [Other])).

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

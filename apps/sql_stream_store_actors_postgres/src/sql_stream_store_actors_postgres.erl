%%%-------------------------------------------------------------------
%% @doc Postgres cursor adapter.
%%
%% Connect, bind, and map `duplicate`. This module does not fold, does
%% not call `sql_stream_store`, and does not decide who starts.
%%
%% Each call uses `connect` from `start_link/1`, runs the statement or
%% script it was given, and `epgsql:close/1`. It does not register the
%% store codec and does not take a connection from the store process.
%% A failed close does not replace the query result.
%%
%% `{text, _}` binds as `varchar`. `{int, _}` binds as `int8` so a
%% value above `16#7fffffff` survives. There is no `{bytes, _}` param.
%% The SQL casts the version when the column is 32-bit.
%%
%% `{ok, Count}` is the row count. Zero is a missing `streams` row on
%% `insert_cursor`, not `duplicate`. A zero-row `RETURNING` is that
%% same count. Do not map it to `duplicate`. SQLSTATE `23505`
%% (`unique_violation` in epgsql 4.7.1's `#error{}` tuple) is the atom
%% `duplicate`. Any other query error is `{error, {SQLSTATE, Codename}}`.
%% Message and Extra are dropped. Postgres DETAIL often contains
%% `Failing row contains (...)`, which can be payload.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_postgres).

-behaviour(sql_stream_store_actors_cursor).

-export([
    start_link/1,
    exec/3,
    exec_script/2,
    format_status/1
]).

-spec start_link(map()) -> {ok, {cursor, module(), map()}} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case maps:get(connect, Opts, undefined) of
        Connect when is_function(Connect, 0) ->
            case schema(Opts) of
                {ok, Schema} ->
                    {ok, {cursor, ?MODULE, #{
                        connect => Connect,
                        schema => Schema,
                        app => ?MODULE
                    }}};
                {error, _} = Error ->
                    Error
            end;
        _ ->
            {error, bad_options}
    end;
start_link(_Opts) ->
    {error, bad_options}.

-spec exec(map(), binary(), [sql_stream_store_actors_cursor:param()]) ->
    {ok, sql_stream_store_actors_cursor:rows()}
    | {ok, non_neg_integer()}
    | duplicate
    | {error, term()}.
exec(#{connect := Connect}, Sql, Params) when is_binary(Sql), is_list(Params) ->
    case bind_params(Params) of
        {ok, Types, Values} ->
            with_connection(Connect, fun(Conn) ->
                query(Conn, Sql, Types, Values)
            end);
        {error, _} = Error ->
            Error
    end;
exec(_State, _Sql, _Params) ->
    {error, bad_args}.

-spec exec_script(map(), binary()) -> ok | {error, term()}.
exec_script(#{connect := Connect}, Sql) when is_binary(Sql) ->
    with_connection(Connect, fun(Conn) ->
        script_result(epgsql:squery(Conn, Sql))
    end);
exec_script(_State, _Sql) ->
    {error, bad_args}.

schema(Opts) ->
    case maps:get(schema, Opts, <<"dbo">>) of
        Schema when is_binary(Schema) ->
            {ok, Schema};
        Schema ->
            {error, {bad_schema, Schema}}
    end.

bind_params(Params) ->
    bind_params(Params, [], []).

bind_params([], Types, Values) ->
    {ok, lists:reverse(Types), lists:reverse(Values)};
bind_params([{text, Bin} | Rest], Types, Values) when is_binary(Bin) ->
    bind_params(Rest, [varchar | Types], [Bin | Values]);
bind_params([{int, N} | Rest], Types, Values) when is_integer(N) ->
    bind_params(Rest, [int8 | Types], [N | Values]);
bind_params([_Other | _], _Types, _Values) ->
    {error, bad_param}.

%% Run the statement text. Do not choose SQL from an op name.
query(Conn, Sql, Types, Values) ->
    case epgsql:parse(Conn, Sql, Types) of
        {ok, Statement} ->
            query_result(epgsql:prepared_query(Conn, Statement, Values));
        Other ->
            query_result(Other)
    end.

%% `{ok, Count}` is a row count, including zero. A `SELECT` is
%% `{ok, Cols, Rows}` and an empty row list stays `{ok, []}`.
query_result({ok, Count}) when is_integer(Count), Count >= 0 ->
    {ok, Count};
query_result({ok, Count, Cols, []}) when is_integer(Count), Count >= 0, is_list(Cols) ->
    {ok, Count};
query_result({ok, _Count, Cols, Rows}) when is_list(Cols), is_list(Rows) ->
    {ok, normalize_rows(Cols, Rows)};
query_result({ok, Cols, Rows}) when is_list(Cols), is_list(Rows) ->
    {ok, normalize_rows(Cols, Rows)};
query_result({error, Reason}) ->
    case unique_violation(Reason) of
        true ->
            duplicate;
        false ->
            mask_error(Reason)
    end;
query_result(_Other) ->
    {error, unexpected_result}.

%% Spiked on epgsql 4.7.1. The record is not included; the header is not
%% on the default code path. Shape:
%% `{error, error, <<"23505">>, unique_violation, Message, Extra}`.
unique_violation({error, _Severity, <<"23505">>, _Codename, _Message, _Extra}) ->
    true;
unique_violation({error, _Severity, _Code, unique_violation, _Message, _Extra}) ->
    true;
unique_violation(_) ->
    false.

normalize_rows(Cols, Rows) ->
    Types = [column_type(Col) || Col <- Cols],
    [normalize_row(Types, row_cells(Row)) || Row <- Rows].

column_type({column, _Name, Type, _Oid, _Size, _Modifier, _Format, _Table, _Attr}) ->
    Type;
column_type(_) ->
    unknown.

row_cells(Row) when is_tuple(Row) ->
    tuple_to_list(Row);
row_cells(Row) when is_list(Row) ->
    Row.

normalize_row(Types, Cells) ->
    normalize_row(Types, Cells, []).

normalize_row([], [], Acc) ->
    lists:reverse(Acc);
normalize_row([Type | Types], [Cell | Cells], Acc) ->
    normalize_row(Types, Cells, [normalize_cell(Type, Cell) | Acc]);
normalize_row([], Cells, Acc) ->
    lists:reverse(Acc) ++ [normalize_cell(unknown, Cell) || Cell <- Cells].

normalize_cell(_Type, null) ->
    null;
normalize_cell(_Type, undefined) ->
    null;
normalize_cell(bool, Value) ->
    bool_cell(Value);
normalize_cell(bytea, Bin) when is_binary(Bin) ->
    Bin;
normalize_cell(bytea, List) when is_list(List) ->
    list_to_binary(List);
normalize_cell(Type, Bin) when is_binary(Bin), Type =:= text; is_binary(Bin), Type =:= varchar; is_binary(Bin), Type =:= bpchar ->
    Bin;
normalize_cell(Type, List) when is_list(List), Type =:= text; is_list(List), Type =:= varchar; is_list(List), Type =:= bpchar ->
    unicode:characters_to_binary(List);
normalize_cell(Type, Int) when is_integer(Int), Type =:= int2; is_integer(Int), Type =:= int4; is_integer(Int), Type =:= int8 ->
    Int;
normalize_cell(unknown, true) ->
    true;
normalize_cell(unknown, false) ->
    false;
normalize_cell(unknown, Bin) when is_binary(Bin) ->
    Bin;
normalize_cell(unknown, Int) when is_integer(Int) ->
    Int;
normalize_cell(_Type, Cell) ->
    Cell.

bool_cell(true) ->
    true;
bool_cell(false) ->
    false;
bool_cell(<<"t">>) ->
    true;
bool_cell(<<"f">>) ->
    false;
bool_cell(<<"T">>) ->
    true;
bool_cell(<<"F">>) ->
    false;
bool_cell(<<"true">>) ->
    true;
bool_cell(<<"false">>) ->
    false;
bool_cell(1) ->
    true;
bool_cell(0) ->
    false;
bool_cell(Other) ->
    Other.

script_result(ok) ->
    ok;
script_result({ok, _}) ->
    ok;
script_result({ok, _, _}) ->
    ok;
script_result({ok, _, _, _}) ->
    ok;
script_result({error, Reason}) ->
    mask_error(Reason);
script_result(Results) when is_list(Results) ->
    script_results(Results);
script_result(_Other) ->
    {error, unexpected_result}.

%% Keep SQLSTATE and the code name. Drop severity, message, and extra.
%% A driver atom such as `closed` stays. Anything else is `query_failed`.
mask_error({error, _Severity, Code, Codename, _Message, _Extra}) when is_binary(Code) ->
    {error, {Code, safe_codename(Codename)}};
mask_error(Reason) when is_atom(Reason) ->
    {error, Reason};
mask_error(_Reason) ->
    {error, query_failed}.

safe_codename(Codename) when is_atom(Codename) ->
    Codename;
safe_codename(_Codename) ->
    unknown.

script_results([]) ->
    ok;
script_results([Result | Rest]) ->
    case script_result(Result) of
        ok ->
            script_results(Rest);
        {error, _} = Error ->
            Error
    end.

with_connection(Connect, Fun) ->
    case Connect() of
        {ok, Conn} ->
            try Fun(Conn) of
                Result ->
                    close_quietly(Conn),
                    Result
            catch
                Class:Reason:Stack ->
                    close_quietly(Conn),
                    erlang:raise(Class, Reason, Stack)
            end;
        {error, _} = Error ->
            Error;
        _Other ->
            {error, bad_connect}
    end.

close_quietly(Conn) ->
    try epgsql:close(Conn) of
        _ ->
            ok
    catch
        _:_ ->
            ok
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

%%%-------------------------------------------------------------------
%% @doc SQL Server cursor adapter against the sibling container.
%%
%% Calls go through `sql_stream_store_actors_cursor`. The store schema
%% already exists. The adapter opens its own connection.
%% @end
%%%-------------------------------------------------------------------

-module(mssql_cursor_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    suite/0,
    all/0,
    init_per_suite/1,
    end_per_suite/1,
    init_per_testcase/2,
    end_per_testcase/2,
    ensure_twice/1,
    insert_missing_stream/1,
    insert_read_large_position/1,
    second_insert_is_duplicate/1,
    update_cursor_changes_bound/1,
    delete_supervisor_drops_cursor/1,
    delete_child_leaves_cursor/1,
    format_status_masks_connect/1,
    errors_hide_connect_and_params/1,
    appup_from_1_2_0/1
]).

%% Odd offsets from 2^53 are not exact in IEEE doubles. A float bind
%% cannot round-trip these. Both are above 16#7fffffff.
-define(BIG, ((1 bsl 53) + 3)).
-define(BIG2, ((1 bsl 53) + 11)).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        ensure_twice,
        insert_missing_stream,
        insert_read_large_position,
        second_insert_is_duplicate,
        update_cursor_changes_bound,
        delete_supervisor_drops_cursor,
        delete_child_leaves_cursor,
        format_status_masks_connect,
        errors_hide_connect_and_params,
        appup_from_1_2_0
    ].

%% Common Test calls `init_per_suite/1` when `end_per_suite/1` is
%% exported. A missing one is `undef`, and every case is skipped.
%% That callback runs in another process. A linked store dies with it,
%% so the store starts in `init_per_testcase`.
init_per_suite(Config) ->
    Config.

init_per_testcase(_Name, Config) ->
    ct:timetrap({minutes, 10}),
    {ok, Fixture} = sql_stream_store_mssql_fixture:start(),
    try
        start_cursor(Fixture, Config)
    catch
        Class:Reason:Stack ->
            _ = sql_stream_store_mssql_fixture:stop(Fixture),
            remove_mssql_container(),
            erlang:raise(Class, Reason, Stack)
    end.

remove_mssql_container() ->
    try sql_stream_store_mssql_container:remove_if_used() of
        _ -> ok
    catch
        _:_ -> ok
    end,
    os:cmd("docker rm -f sql-stream-store-tests-mssql >/dev/null 2>&1"),
    ok.

end_per_suite(_Config) ->
    sql_stream_store_mssql_container:remove_if_used(),
    os:cmd("docker rm -f sql-stream-store-tests-mssql >/dev/null 2>&1"),
    ok.

end_per_testcase(_Name, Config) ->
    case ?config(store, Config) of
        undefined ->
            ok;
        Store ->
            sql_stream_store:dispose(Store)
    end,
    case ?config(fixture, Config) of
        undefined ->
            ok;
        Fixture ->
            sql_stream_store_mssql_fixture:stop(Fixture)
    end,
    ok.

ensure_twice(Config) ->
    Cursor = ?config(cursor, Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor).

insert_missing_stream(Config) ->
    Id = <<"missing-stream">>,
    {error, {missing_stream, Id}} =
        sql_stream_store_actors_cursor:insert_cursor(?config(cursor, Config), Id, 0, 1).

insert_read_large_position(Config) ->
    Id = <<"supervisor-bound">>,
    ok = append(?config(store, Config), Id, <<"00000000-0000-0000-0000-000000000001">>),
    ok = sql_stream_store_actors_cursor:insert_cursor(?config(cursor, Config), Id, 4, ?BIG),
    {ok, {4, Position}} =
        sql_stream_store_actors_cursor:read_cursor(?config(cursor, Config), Id),
    true = Position > 16#7fffffff,
    ?BIG = Position.

second_insert_is_duplicate(Config) ->
    Id = <<"supervisor-dup">>,
    ok = append(?config(store, Config), Id, <<"00000000-0000-0000-0000-000000000002">>),
    Cursor = ?config(cursor, Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 1, ?BIG),
    duplicate = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 1, ?BIG).

update_cursor_changes_bound(Config) ->
    Id = <<"supervisor-update">>,
    ok = append(?config(store, Config), Id, <<"00000000-0000-0000-0000-000000000003">>),
    Cursor = ?config(cursor, Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 4, ?BIG),
    ok = sql_stream_store_actors_cursor:update_cursor(Cursor, Id, 9, ?BIG2),
    {ok, {9, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id),
    true = Position > 16#7fffffff,
    ?BIG2 = Position.

delete_supervisor_drops_cursor(Config) ->
    Id = <<"supervisor-drop">>,
    Store = ?config(store, Config),
    ok = append(Store, Id, <<"00000000-0000-0000-0000-000000000004">>),
    Cursor = ?config(cursor, Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 2, ?BIG),
    ok = sql_stream_store:delete_stream(Store, Id, ?EXPECTED_VERSION_ANY),
    {ok, none} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

delete_child_leaves_cursor(Config) ->
    Supervisor = <<"supervisor-keep">>,
    Child = <<"child-drop">>,
    Store = ?config(store, Config),
    ok = append(Store, Supervisor, <<"00000000-0000-0000-0000-000000000005">>),
    ok = append(Store, Child, <<"00000000-0000-0000-0000-000000000006">>),
    Cursor = ?config(cursor, Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Supervisor, 6, ?BIG),
    ok = sql_stream_store:delete_stream(Store, Child, ?EXPECTED_VERSION_ANY),
    {ok, {6, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Supervisor),
    true = Position > 16#7fffffff,
    ?BIG = Position.

start_cursor(Fixture, Config) ->
    Database = maps:get(database, Fixture),
    Schema = list_to_binary(maps:get(schema, Fixture)),
    Connect = fun() -> sql_stream_store_mssql_container:connect(Database) end,
    {ok, {cursor, sql_stream_store_actors_mssql, State} = Cursor} =
        sql_stream_store_actors_mssql:start_link(#{connect => Connect, schema => Schema}),
    #{
        app := sql_stream_store_actors_mssql,
        schema := Schema,
        connect := Connect
    } = State,
    true = is_function(Connect, 0),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    [
        {fixture, Fixture},
        {cursor, Cursor},
        {store, maps:get(store, Fixture)},
        {database, Database}
        | Config
    ].

append(Store, StreamId, MessageId) ->
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [#new_stream_message{
            message_id = MessageId,
            type = <<"cursor">>,
            json_data = <<"{}">>,
            json_metadata = undefined
        }]
    ),
    ok.

format_status_masks_connect(Config) ->
    {cursor, Mod, State} = ?config(cursor, Config),
    true = is_function(maps:get(connect, State), 0),
    Formatted = Mod:format_status(#{state => State}),
    masked = maps:get(connect, maps:get(state, Formatted)),
    false = maps:get(connect, maps:get(state, Formatted)) =:= maps:get(connect, State).

errors_hide_connect_and_params(Config) ->
    Secret = <<"cursor-option-secret">>,
    Payload = <<"cursor-payload-secret">>,
    Connect = fun() -> Secret, {error, unused} end,
    {error, StartReason} = sql_stream_store_actors_mssql:start_link(#{
        connect => not_a_fun,
        password => Secret
    }),
    false = contains_term(StartReason, Secret),
    false = contains_term(StartReason, Connect),
    {cursor, Mod, State} = ?config(cursor, Config),
    {error, ExecReason} = Mod:exec(State, not_sql, [{text, Payload}]),
    false = contains_term(ExecReason, Payload),
    false = contains_term(ExecReason, maps:get(connect, State)),
    {error, ParamReason} = Mod:exec(State, <<"select 1">>, [Payload]),
    false = contains_term(ParamReason, Payload).

appup_from_1_2_0(_Config) ->
    Path = appup_path(),
    {ok, [{"1.3.0", Up, Down}]} = file:consult(Path),
    Load = {load_module, sql_stream_store_actors_mssql, soft_purge, soft_purge, []},
    [{"1.2.0", [Load]}] = Up,
    [{"1.2.0", [Load]}] = Down.

appup_path() ->
    Src = filename:join([
        filename:dirname(filename:dirname(code:which(?MODULE))),
        "src",
        "sql_stream_store_actors_mssql.appup"
    ]),
    case filelib:is_file(Src) of
        true ->
            Src;
        false ->
            filename:join([
                code:lib_dir(sql_stream_store_actors_mssql),
                "ebin",
                "sql_stream_store_actors_mssql.appup"
            ])
    end.

contains_term(Term, Needle) ->
    Bin = iolist_to_binary(io_lib:format("~0p", [Term])),
    Need = iolist_to_binary(io_lib:format("~0p", [Needle])),
    binary:match(Bin, Need) =/= nomatch orelse
        (is_binary(Needle) andalso binary:match(Bin, Needle) =/= nomatch).

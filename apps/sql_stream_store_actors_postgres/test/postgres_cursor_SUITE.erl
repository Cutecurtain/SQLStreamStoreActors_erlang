%%%-------------------------------------------------------------------
%% @doc Postgres cursor adapter against the sibling fixture.
%%
%% The store schema already exists. Cursor calls go through
%% `sql_stream_store_actors_cursor`. The adapter opens its own
%% connection. It does not take the fixture connection.
%% @end
%%%-------------------------------------------------------------------

-module(postgres_cursor_SUITE).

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
    read_bigint_position/1,
    second_insert_is_duplicate/1,
    update_cursor_changes_the_bound/1,
    delete_supervisor_cascades/1,
    delete_child_leaves_cursor/1,
    format_status_masks_connect/1,
    errors_hide_connect_and_params/1,
    query_error_keeps_sqlstate_and_codename/1,
    unexpected_connect_hides_return/1,
    appup_from_1_2_0/1
]).

-define(MESSAGE_ID, <<"00000000-0000-0000-0000-000000000001">>).
%% One past int4 max. An int4 bind cannot encode this.
-define(BIG_POSITION, 16#80000000).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        ensure_twice,
        insert_missing_stream,
        read_bigint_position,
        second_insert_is_duplicate,
        update_cursor_changes_the_bound,
        delete_supervisor_cascades,
        delete_child_leaves_cursor,
        format_status_masks_connect,
        errors_hide_connect_and_params,
        query_error_keeps_sqlstate_and_codename,
        unexpected_connect_hides_return,
        appup_from_1_2_0
    ].

init_per_suite(Config) ->
    {ok, _} = application:ensure_all_started(sql_stream_store_postgres),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    Config.

end_per_suite(_Config) ->
    sql_stream_store_postgres_container:remove_if_used(),
    os:cmd("docker rm -f sql-stream-store-tests-postgres >/dev/null 2>&1"),
    ok.

init_per_testcase(ensure_twice, Config) ->
    start(Config, false);
init_per_testcase(_Case, Config) ->
    start(Config, true).

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_postgres_fixture:stop(?config(fixture, Config)),
    ok.

ensure_twice(Config) ->
    Cursor = ?config(cursor, Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor).

insert_missing_stream(Config) ->
    Cursor = ?config(cursor, Config),
    Id = <<"no-such-supervisor">>,
    {error, {missing_stream, Id}} =
        sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 0, ?BIG_POSITION).

read_bigint_position(Config) ->
    Cursor = ?config(cursor, Config),
    Id = <<"supervisor-bigint">>,
    ok = append(?config(store, Config), Id),
    Version = 3,
    Position = ?BIG_POSITION,
    true = Position > 16#7fffffff,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

second_insert_is_duplicate(Config) ->
    Cursor = ?config(cursor, Config),
    Id = <<"supervisor-dup">>,
    ok = append(?config(store, Config), Id),
    Version = 1,
    Position = ?BIG_POSITION,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position),
    duplicate = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version + 1, Position + 1),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

update_cursor_changes_the_bound(Config) ->
    Cursor = ?config(cursor, Config),
    Id = <<"supervisor-update">>,
    ok = append(?config(store, Config), Id),
    Version = 1,
    Position = ?BIG_POSITION,
    NextVersion = 4,
    NextPosition = 16#100000000,
    true = NextPosition > 16#7fffffff,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id),
    ok = sql_stream_store_actors_cursor:update_cursor(Cursor, Id, NextVersion, NextPosition),
    {ok, {NextVersion, NextPosition}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

delete_supervisor_cascades(Config) ->
    Cursor = ?config(cursor, Config),
    Store = ?config(store, Config),
    Id = <<"supervisor-delete">>,
    ok = append(Store, Id),
    Version = 2,
    Position = ?BIG_POSITION,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id),
    ok = sql_stream_store:delete_stream(Store, Id, ?EXPECTED_VERSION_ANY),
    {ok, none} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

delete_child_leaves_cursor(Config) ->
    Cursor = ?config(cursor, Config),
    Store = ?config(store, Config),
    Supervisor = <<"supervisor-kept">>,
    Child = <<"child-deleted">>,
    ok = append(Store, Supervisor),
    ok = append(Store, Child),
    Version = 5,
    Position = ?BIG_POSITION,
    true = Position > 16#7fffffff,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Supervisor, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Supervisor),
    ok = sql_stream_store:delete_stream(Store, Child, ?EXPECTED_VERSION_ANY),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Supervisor).

start(Config, Ensure) ->
    {ok, Fixture} = sql_stream_store_postgres_fixture:start(),
    try
        started(Config, Fixture, Ensure)
    catch
        Class:Reason:Stack ->
            _ = sql_stream_store_postgres_fixture:stop(Fixture),
            remove_postgres_container(),
            erlang:raise(Class, Reason, Stack)
    end.

remove_postgres_container() ->
    try sql_stream_store_postgres_container:remove_if_used() of
        _ -> ok
    catch
        _:_ -> ok
    end,
    os:cmd("docker rm -f sql-stream-store-tests-postgres >/dev/null 2>&1"),
    ok.

started(Config, Fixture, Ensure) ->
    Database = maps:get(database, Fixture),
    <<"dbo">> = Schema = maps:get(schema, Fixture),
    Connect = fun() -> sql_stream_store_postgres_container:connect(Database) end,
    {ok, {cursor, sql_stream_store_actors_postgres, #{
        app := sql_stream_store_actors_postgres,
        schema := Schema
    }} = Cursor} = sql_stream_store_actors_postgres:start_link(#{
        connect => Connect,
        schema => Schema
    }),
    case Ensure of
        true ->
            ok = sql_stream_store_actors_cursor:ensure_schema(Cursor);
        false ->
            ok
    end,
    [{fixture, Fixture}, {cursor, Cursor}, {store, maps:get(store, Fixture)} | Config].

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
    {error, StartReason} = sql_stream_store_actors_postgres:start_link(#{
        connect => not_a_fun,
        password => Secret
    }),
    bad_options = StartReason,
    false = contains_term(StartReason, Secret),
    false = contains_term(StartReason, Connect),
    {cursor, Mod, State} = ?config(cursor, Config),
    {error, ExecReason} = Mod:exec(State, not_sql, [{text, Payload}]),
    false = contains_term(ExecReason, Payload),
    false = contains_term(ExecReason, maps:get(connect, State)),
    {error, ParamReason} = Mod:exec(State, <<"select 1">>, [Payload]),
    false = contains_term(ParamReason, Payload).

%% DETAIL on a check violation is `Failing row contains (...)`.
%% The adapter must keep SQLSTATE and the code name and drop that text.
query_error_keeps_sqlstate_and_codename(Config) ->
    {cursor, Mod, State} = ?config(cursor, Config),
    Payload = <<"cursor-payload-secret">>,
    Table = <<"actor_cursor_mask_probe">>,
    ok = Mod:exec_script(
        State,
        <<
            "DROP TABLE IF EXISTS actor_cursor_mask_probe;"
            "CREATE TABLE actor_cursor_mask_probe ("
            "payload text NOT NULL,"
            "CONSTRAINT actor_cursor_mask_probe_payload_check "
            "CHECK (payload = 'ok')"
            ")"
        >>
    ),
    try
        {error, ExecReason} = Mod:exec(
            State,
            <<"INSERT INTO actor_cursor_mask_probe (payload) VALUES ($1)">>,
            [{text, Payload}]
        ),
        {<<"23514">>, check_violation} = ExecReason,
        false = contains_term(ExecReason, Payload),
        false = contains_term(ExecReason, <<"Failing row">>),
        {error, ScriptReason} = Mod:exec_script(
            State,
            <<"INSERT INTO actor_cursor_mask_probe (payload) VALUES ('cursor-payload-secret')">>
        ),
        {<<"23514">>, check_violation} = ScriptReason,
        false = contains_term(ScriptReason, Payload),
        false = contains_term(ScriptReason, <<"Failing row">>)
    after
        _ = Mod:exec_script(State, <<"DROP TABLE IF EXISTS ", Table/binary>>)
    end.

unexpected_connect_hides_return(Config) ->
    Secret = <<"cursor-connect-secret">>,
    Schema = maps:get(schema, ?config(fixture, Config)),
    Connect = fun() -> {not_a_connection, Secret} end,
    {ok, {cursor, Mod, State}} = sql_stream_store_actors_postgres:start_link(#{
        connect => Connect,
        schema => Schema
    }),
    {error, ExecReason} = Mod:exec(State, <<"select 1">>, []),
    bad_connect = ExecReason,
    false = contains_term(ExecReason, Secret),
    {error, ScriptReason} = Mod:exec_script(State, <<"select 1">>),
    bad_connect = ScriptReason,
    false = contains_term(ScriptReason, Secret).

appup_from_1_2_0(_Config) ->
    Path = appup_path(),
    {ok, [{"1.3.0", Up, Down}]} = file:consult(Path),
    Load = {load_module, sql_stream_store_actors_postgres, soft_purge, soft_purge, []},
    [{"1.2.0", [Load]}] = Up,
    [{"1.2.0", [Load]}] = Down.

appup_path() ->
    Src = filename:join([
        filename:dirname(filename:dirname(code:which(?MODULE))),
        "src",
        "sql_stream_store_actors_postgres.appup"
    ]),
    case filelib:is_file(Src) of
        true ->
            Src;
        false ->
            filename:join([
                code:lib_dir(sql_stream_store_actors_postgres),
                "ebin",
                "sql_stream_store_actors_postgres.appup"
            ])
    end.

contains_term(Term, Needle) ->
    Bin = iolist_to_binary(io_lib:format("~0p", [Term])),
    Need = iolist_to_binary(io_lib:format("~0p", [Needle])),
    binary:match(Bin, Need) =/= nomatch orelse
        (is_binary(Needle) andalso binary:match(Bin, Needle) =/= nomatch).

append(Store, StreamId) ->
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [#new_stream_message{
            message_id = ?MESSAGE_ID,
            type = <<"test">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = undefined
        }]
    ),
    ok.

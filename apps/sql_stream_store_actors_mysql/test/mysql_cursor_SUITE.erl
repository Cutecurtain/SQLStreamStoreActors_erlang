%%%-------------------------------------------------------------------
%% @doc MySQL cursor adapter against the sibling container.
%%
%% The suite calls `sql_stream_store_actors_cursor`. The adapter does
%% not. `store_opts/1` is not exported by the fixture. This rebuilds
%% the connect fun it passes to the store, from
%% `sql_stream_store_mysql_container:connection_opts/1`.
%% @end
%%%-------------------------------------------------------------------

-module(mysql_cursor_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    all/0,
    suite/0,
    init_per_suite/1,
    end_per_suite/1,
    ensure_twice/1,
    insert_missing_stream/1,
    insert_read_large_position/1,
    insert_duplicate/1,
    update_cursor_changes_bound/1,
    delete_supervisor_drops_cursor/1,
    delete_child_keeps_cursor/1,
    format_status_masks_connect/1,
    errors_hide_connect_and_params/1,
    appup_from_1_2_0/1
]).

%% Just above signed 32-bit max. A TYPE_LONG bind does not survive.
-define(LARGE_POSITION, 16#80000000).

all() ->
    [
        ensure_twice,
        insert_missing_stream,
        insert_read_large_position,
        insert_duplicate,
        update_cursor_changes_bound,
        delete_supervisor_drops_cursor,
        delete_child_keeps_cursor,
        format_status_masks_connect,
        errors_hide_connect_and_params,
        appup_from_1_2_0
    ].

suite() ->
    [{timetrap, {minutes, 15}}].

%% The fixture links its connection and owns the clock ETS. Common Test
%% exits the init process after it returns, which would take those with
%% it. A process spawned here owns them until end_per_suite.
init_per_suite(Config) ->
    Parent = self(),
    Owner = spawn(fun() -> owner_loop(Parent) end),
    receive
        {Owner, {ok, Extra}} ->
            [{owner, Owner} | Extra] ++ Config;
        {Owner, {error, Reason}} ->
            remove_mysql_container(),
            ct:fail(Reason)
    after 600000 ->
        remove_mysql_container(),
        ct:fail(fixture_timeout)
    end.

remove_mysql_container() ->
    try sql_stream_store_mysql_container:remove_if_used() of
        _ -> ok
    catch
        _:_ -> ok
    end,
    os:cmd("docker rm -f sql-stream-store-tests-mysql >/dev/null 2>&1"),
    ok.

end_per_suite(Config) ->
    dispose(?config(store, Config)),
    case ?config(fixture, Config) of
        undefined ->
            ok;
        Fixture ->
            sql_stream_store_mysql_fixture:stop(Fixture)
    end,
    case ?config(owner, Config) of
        undefined ->
            ok;
        Owner when is_pid(Owner) ->
            Owner ! stop,
            ok
    end,
    sql_stream_store_mysql_container:remove_if_used(),
    os:cmd("docker rm -f sql-stream-store-tests-mysql >/dev/null 2>&1"),
    ok.

owner_loop(Parent) ->
    Result = try start_fixture() of
        {ok, Extra} ->
            {ok, Extra}
    catch
        Class:Reason:Stack ->
            {error, {Class, Reason, Stack}}
    end,
    Parent ! {self(), Result},
    case Result of
        {ok, _} ->
            receive
                stop ->
                    ok
            end;
        {error, _} ->
            ok
    end.

start_fixture() ->
    %% MySQL 5.6 creates the database as latin1 unless the server
    %% default is utf8mb4. Set the default before the fixture creates
    %% the database. Do not edit the sibling.
    ok = sql_stream_store_mysql_container:ensure_started(),
    ok = utf8mb4_server(),
    {ok, Fixture} = sql_stream_store_mysql_fixture:start(),
    try
        Database = maps:get(database, Fixture),
        Connect = connect_fun(Database),
        {ok, Cursor} = sql_stream_store_actors_mysql:start_link(#{connect => Connect}),
        ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
        {ok, [
            {fixture, Fixture},
            {cursor, Cursor},
            {store, maps:get(store, Fixture)},
            {connect, Connect}
        ]}
    catch
        Class:Reason:Stack ->
            _ = sql_stream_store_mysql_fixture:stop(Fixture),
            erlang:raise(Class, Reason, Stack)
    end.

ensure_twice(Config) ->
    Cursor = cursor(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor).

insert_missing_stream(Config) ->
    Id = <<"cursor-missing">>,
    {error, {missing_stream, Id}} = sql_stream_store_actors_cursor:insert_cursor(
        cursor(Config),
        Id,
        0,
        1
    ).

insert_read_large_position(Config) ->
    StreamId = <<"cursor-large">>,
    Version = append(Config, StreamId, <<"00000000-0000-0000-0000-000000000101">>),
    Position = ?LARGE_POSITION,
    ok = sql_stream_store_actors_cursor:insert_cursor(cursor(Config), StreamId, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(cursor(Config), StreamId),
    true = Position > 16#7fffffff.

insert_duplicate(Config) ->
    StreamId = <<"cursor-duplicate">>,
    Version = append(Config, StreamId, <<"00000000-0000-0000-0000-000000000102">>),
    Position = ?LARGE_POSITION,
    Cursor = cursor(Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, StreamId, Version, Position),
    duplicate = sql_stream_store_actors_cursor:insert_cursor(Cursor, StreamId, Version, Position).

update_cursor_changes_bound(Config) ->
    StreamId = <<"cursor-update">>,
    Version = append(Config, StreamId, <<"00000000-0000-0000-0000-000000000103">>),
    Position = ?LARGE_POSITION,
    Cursor = cursor(Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, StreamId, Version, Position),
    NewVersion = Version + 2,
    NewPosition = Position + 16#10000,
    ok = sql_stream_store_actors_cursor:update_cursor(Cursor, StreamId, NewVersion, NewPosition),
    {ok, {NewVersion, NewPosition}} = sql_stream_store_actors_cursor:read_cursor(Cursor, StreamId),
    true = NewPosition > 16#7fffffff,
    true = NewPosition =/= Position.

delete_supervisor_drops_cursor(Config) ->
    StreamId = <<"cursor-delete-sup">>,
    Version = append(Config, StreamId, <<"00000000-0000-0000-0000-000000000104">>),
    Position = ?LARGE_POSITION,
    Cursor = cursor(Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, StreamId, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, StreamId),
    ok = sql_stream_store:delete_stream(?config(store, Config), StreamId, ?EXPECTED_VERSION_ANY),
    {ok, none} = sql_stream_store_actors_cursor:read_cursor(Cursor, StreamId).

delete_child_keeps_cursor(Config) ->
    SupervisorId = <<"cursor-child-sup">>,
    ChildId = <<"cursor-child">>,
    Version = append(Config, SupervisorId, <<"00000000-0000-0000-0000-000000000105">>),
    _ChildVersion = append(Config, ChildId, <<"00000000-0000-0000-0000-000000000106">>),
    Position = ?LARGE_POSITION,
    Cursor = cursor(Config),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, SupervisorId, Version, Position),
    {ok, Bound} = sql_stream_store_actors_cursor:read_cursor(Cursor, SupervisorId),
    {Version, Position} = Bound,
    ok = sql_stream_store:delete_stream(?config(store, Config), ChildId, ?EXPECTED_VERSION_ANY),
    {ok, Bound} = sql_stream_store_actors_cursor:read_cursor(Cursor, SupervisorId).

cursor(Config) ->
    ?config(cursor, Config).

utf8mb4_server() ->
    {ok, Conn} = mysql:start_link(sql_stream_store_mysql_container:connection_opts(undefined)),
    try
        ok = mysql:query(Conn, <<"SET GLOBAL character_set_server = utf8mb4">>),
        ok = mysql:query(Conn, <<"SET GLOBAL collation_server = utf8mb4_unicode_ci">>)
    after
        stop_conn(Conn)
    end.

%% Same options the fixture closes over. `store_opts/1` is private there.
connect_fun(Database) ->
    Opts = lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ),
    fun() -> mysql:start_link(Opts) end.

append(Config, StreamId, MessageId) ->
    {ok, #append_result{current_version = Version}} = sql_stream_store:append_to_stream(
        ?config(store, Config),
        StreamId,
        ?EXPECTED_VERSION_ANY,
        [#new_stream_message{
            message_id = MessageId,
            type = <<"T">>,
            json_data = <<"{}">>,
            json_metadata = undefined
        }]
    ),
    Version.

stop_conn(Conn) ->
    try mysql:stop(Conn) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

dispose(undefined) ->
    ok;
dispose(Store) ->
    try sql_stream_store:dispose(Store) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

format_status_masks_connect(Config) ->
    {cursor, Mod, State} = cursor(Config),
    true = is_function(maps:get(connect, State), 0),
    Formatted = Mod:format_status(#{state => State}),
    masked = maps:get(connect, maps:get(state, Formatted)),
    false = maps:get(connect, maps:get(state, Formatted)) =:= maps:get(connect, State).

errors_hide_connect_and_params(Config) ->
    Secret = <<"cursor-option-secret">>,
    Payload = <<"cursor-payload-secret">>,
    Connect = fun() -> Secret, {error, unused} end,
    {error, StartReason} = sql_stream_store_actors_mysql:start_link(#{
        connect => not_a_fun,
        password => Secret
    }),
    false = contains_term(StartReason, Secret),
    false = contains_term(StartReason, Connect),
    {cursor, Mod, State} = cursor(Config),
    {error, ExecReason} = Mod:exec(State, not_sql, [{text, Payload}]),
    false = contains_term(ExecReason, Payload),
    false = contains_term(ExecReason, maps:get(connect, State)),
    {error, ParamReason} = Mod:exec(State, <<"select 1">>, [Payload]),
    false = contains_term(ParamReason, Payload).

appup_from_1_2_0(_Config) ->
    Path = appup_path(),
    {ok, [{"1.3.0", Up, Down}]} = file:consult(Path),
    Load = {load_module, sql_stream_store_actors_mysql, soft_purge, soft_purge, []},
    [{"1.2.0", [Load]}] = Up,
    [{"1.2.0", [Load]}] = Down.

appup_path() ->
    Src = filename:join([
        filename:dirname(filename:dirname(code:which(?MODULE))),
        "src",
        "sql_stream_store_actors_mysql.appup"
    ]),
    case filelib:is_file(Src) of
        true ->
            Src;
        false ->
            filename:join([
                code:lib_dir(sql_stream_store_actors_mysql),
                "ebin",
                "sql_stream_store_actors_mysql.appup"
            ])
    end.

contains_term(Term, Needle) ->
    Bin = iolist_to_binary(io_lib:format("~0p", [Term])),
    Need = iolist_to_binary(io_lib:format("~0p", [Needle])),
    binary:match(Bin, Need) =/= nomatch orelse
        (is_binary(Needle) andalso binary:match(Bin, Needle) =/= nomatch).

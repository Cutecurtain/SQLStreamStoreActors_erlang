%%%-------------------------------------------------------------------
%% @doc SQLite cursor contract. Temp file, no Docker, no fixture copy.
%%
%% The store opens the file. The adapter connect fun opens the same
%% file on its own connection and closes it after each call.
%% @end
%%%-------------------------------------------------------------------

-module(sqlite_cursor_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    ensure_twice_is_ok/1,
    insert_without_stream_is_missing/1,
    insert_read_large_position/1,
    second_insert_is_duplicate/1,
    update_cursor_changes_bound/1,
    delete_supervisor_drops_cursor/1,
    delete_child_leaves_cursor/1,
    missing_table_is_not_duplicate/1,
    format_status_masks_connect/1,
    errors_hide_connect_and_params/1,
    unexpected_connect_hides_return/1,
    appup_from_1_2_0/1
]).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    [
        ensure_twice_is_ok,
        insert_without_stream_is_missing,
        insert_read_large_position,
        second_insert_is_duplicate,
        update_cursor_changes_bound,
        delete_supervisor_drops_cursor,
        delete_child_leaves_cursor,
        missing_table_is_not_duplicate,
        format_status_masks_connect,
        errors_hide_connect_and_params,
        unexpected_connect_hides_return,
        appup_from_1_2_0
    ].

init_per_testcase(Case, Config) ->
    {ok, _} = application:ensure_all_started(sql_stream_store_sqlite),
    Path = temp_path(Case),
    ok = filelib:ensure_dir(Path),
    ok = file:write_file(Path, <<>>),
    true = filelib:is_regular(Path),
    {ok, Pid} = sql_stream_store_sqlite_store:start(#{
        path => Path,
        get_utc_now => fun() -> erlang:system_time(microsecond) end
    }),
    ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid),
    Store = sql_stream_store:store(sql_stream_store_sqlite_store, Pid),
    Connect = fun() -> esqlite3:open(Path) end,
    {ok, Cursor} = sql_stream_store_actors_sqlite:start_link(#{connect => Connect}),
    [{path, Path}, {store, Store}, {cursor, Cursor} | Config].

end_per_testcase(_Case, Config) ->
    _ = dispose(proplists:get_value(store, Config)),
    _ = delete_db(proplists:get_value(path, Config)),
    ok.

ensure_twice_is_ok(Config) ->
    Cursor = cursor(Config),
    Store = store(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Id = <<"not-created-by-ensure">>,
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(Store, Id, ?STREAM_VERSION_START, 1, false).

insert_without_stream_is_missing(Config) ->
    Cursor = cursor(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Id = <<"missing-supervisor">>,
    {error, {missing_stream, Id}} =
        sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 0, 1).

insert_read_large_position(Config) ->
    Cursor = cursor(Config),
    Store = store(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Id = <<"supervisor-large">>,
    ok = append(Store, Id),
    Version = 4,
    Position = 16#80000000,
    true = Position > 16#7fffffff,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

second_insert_is_duplicate(Config) ->
    Cursor = cursor(Config),
    Store = store(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Id = <<"supervisor-dup">>,
    ok = append(Store, Id),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 1, 16#80000000),
    duplicate = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 2, 16#80000001).

update_cursor_changes_bound(Config) ->
    Cursor = cursor(Config),
    Store = store(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Id = <<"supervisor-update">>,
    ok = append(Store, Id),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 1, 16#80000000),
    Version = 9,
    Position = 16#100000000,
    true = Position > 16#7fffffff,
    ok = sql_stream_store_actors_cursor:update_cursor(Cursor, Id, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

delete_supervisor_drops_cursor(Config) ->
    Cursor = cursor(Config),
    Store = store(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Id = <<"supervisor-delete">>,
    ok = append(Store, Id),
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 3, 16#80000000),
    {ok, {3, 16#80000000}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id),
    ok = sql_stream_store:delete_stream(Store, Id, ?EXPECTED_VERSION_ANY),
    {ok, none} = sql_stream_store_actors_cursor:read_cursor(Cursor, Id).

delete_child_leaves_cursor(Config) ->
    Cursor = cursor(Config),
    Store = store(Config),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    Supervisor = <<"supervisor-kept">>,
    Child = <<"child-deleted">>,
    ok = append(Store, Supervisor),
    ok = append(Store, Child),
    Version = 5,
    Position = 16#80000010,
    ok = sql_stream_store_actors_cursor:insert_cursor(Cursor, Supervisor, Version, Position),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Supervisor),
    ok = sql_stream_store:delete_stream(Store, Child, ?EXPECTED_VERSION_ANY),
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(Store, Child, ?STREAM_VERSION_START, 1, false),
    {ok, {Version, Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, Supervisor).

%% A missing table is SQLITE_ERROR, not a unique violation.
missing_table_is_not_duplicate(Config) ->
    Cursor = cursor(Config),
    Id = <<"no-table">>,
    {error, Reason} = sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, 0, 1),
    false = Reason =:= duplicate.

append(Store, Id) ->
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        Id,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(Id)]
    ),
    ok.

message(Id) ->
    #new_stream_message{
        message_id = <<"11111111-1111-4111-8111-111111111111">>,
        type = <<"child_opened">>,
        json_data = Id,
        json_metadata = <<>>
    }.

cursor(Config) ->
    proplists:get_value(cursor, Config).

store(Config) ->
    proplists:get_value(store, Config).

temp_path(Case) ->
    Name =
        "actors-sqlite-" ++
        atom_to_list(Case) ++
        "-" ++
        integer_to_list(erlang:unique_integer([positive])) ++
        ".db",
    filename:join("/tmp/opencode", Name).

dispose(Store) ->
    try sql_stream_store:dispose(Store) of
        ok ->
            ok;
        Other ->
            Other
    catch
        _:_ ->
            ok
    end.

delete_db(Path) when is_list(Path) ->
    _ = file:delete(Path),
    _ = file:delete(Path ++ "-wal"),
    _ = file:delete(Path ++ "-shm"),
    ok;
delete_db(_) ->
    ok.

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
    {error, StartReason} = sql_stream_store_actors_sqlite:start_link(#{
        connect => not_a_fun,
        password => Secret
    }),
    bad_options = StartReason,
    {error, bad_options} = sql_stream_store_actors_sqlite:start_link(#{}),
    {error, bad_options} = sql_stream_store_actors_sqlite:start_link(not_a_map),
    false = contains_term(StartReason, Secret),
    false = contains_term(StartReason, Connect),
    {cursor, Mod, State} = cursor(Config),
    {error, ExecReason} = Mod:exec(State, not_sql, [{text, Payload}]),
    false = contains_term(ExecReason, Payload),
    false = contains_term(ExecReason, maps:get(connect, State)),
    {error, ParamReason} = Mod:exec(State, <<"select 1">>, [Payload]),
    false = contains_term(ParamReason, Payload).

unexpected_connect_hides_return(_Config) ->
    Secret = <<"cursor-connect-secret">>,
    Connect = fun() -> {not_a_connection, Secret} end,
    {ok, {cursor, Mod, State}} = sql_stream_store_actors_sqlite:start_link(#{
        connect => Connect
    }),
    {error, ExecReason} = Mod:exec(State, <<"select 1">>, []),
    unexpected_connect = ExecReason,
    false = contains_term(ExecReason, Secret),
    {error, ScriptReason} = Mod:exec_script(State, <<"select 1">>),
    unexpected_connect = ScriptReason,
    false = contains_term(ScriptReason, Secret).

appup_from_1_2_0(_Config) ->
    Path = appup_path(),
    {ok, [{"1.3.0", Up, Down}]} = file:consult(Path),
    Load = {load_module, sql_stream_store_actors_sqlite, soft_purge, soft_purge, []},
    [{"1.2.0", [Load]}] = Up,
    [{"1.2.0", [Load]}] = Down.

appup_path() ->
    Src = filename:join([
        filename:dirname(filename:dirname(code:which(?MODULE))),
        "src",
        "sql_stream_store_actors_sqlite.appup"
    ]),
    case filelib:is_file(Src) of
        true ->
            Src;
        false ->
            filename:join([
                code:lib_dir(sql_stream_store_actors_sqlite),
                "ebin",
                "sql_stream_store_actors_sqlite.appup"
            ])
    end.

contains_term(Term, Needle) ->
    Bin = iolist_to_binary(io_lib:format("~0p", [Term])),
    Need = iolist_to_binary(io_lib:format("~0p", [Needle])),
    binary:match(Bin, Need) =/= nomatch orelse
        (is_binary(Needle) andalso binary:match(Bin, Needle) =/= nomatch).

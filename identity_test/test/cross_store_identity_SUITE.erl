%%%-------------------------------------------------------------------
%% @doc One actor script, every store.
%%
%% Not part of root `rebar3 ct`. That would pin every driver. Run:
%%
%%   ( cd identity_test && rebar3 ct )
%%
%% The same commands run against in-memory, SQLite, Postgres, MySQL,
%% and SQL Server. Stream versions, event types, decoded bodies, the
%% directory, and the cursor version must match. Positions and message
%% ids are store-assigned, so they are not part of the comparison.
%% A missing Docker daemon is a failure, not a skip.
%% @end
%%%-------------------------------------------------------------------

-module(cross_store_identity_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_suite/1, end_per_suite/1]).
-export([same_actor_on_every_store/1]).

-define(CLOCK, 1700000000000000).
-define(ROOT, <<"root">>).
-define(CHILD_A, <<"A">>).
-define(CHILD_B, <<"B">>).
-define(CHILD_Q, <<"Q">>).
-define(CHILD_C, <<"child-c">>).

suite() ->
    [{timetrap, {minutes, 20}}].

all() ->
    [same_actor_on_every_store].

init_per_suite(Config) ->
    try
        ok = compile_support(),
        ok = start_apps(),
        Config
    catch
        Class:Reason:Stack ->
            remove_containers(),
            erlang:raise(Class, Reason, Stack)
    end.

end_per_suite(Config) ->
    remove_containers(),
    Config.

same_actor_on_every_store(_Config) ->
    case start_worlds() of
        {ok, Worlds} ->
            try
                compare(Worlds)
            after
                stop_worlds(Worlds)
            end;
        {error, Started, Reason} ->
            stop_worlds(Started),
            ct:fail({store_start, Reason})
    end.

compare(Worlds) ->
    Snapshots = lists:map(fun(World) ->
        Name = maps:get(name, World),
        try
            {Name, run_script(World)}
        catch
            Class:Reason:Stack ->
                ct:pal("~s failed ~p:~p~n~p", [Name, Class, Reason, Stack]),
                erlang:raise(Class, {store_failed, Name, Reason}, Stack)
        end
    end, Worlds),
    [{FirstName, Expected} | Rest] = Snapshots,
    ct:pal("baseline ~s ~p", [FirstName, Expected]),
    lists:foreach(fun({Name, Got}) ->
        case Got of
            Expected ->
                ct:pal("~s matches", [Name]);
            _ ->
                ct:pal("~s differs~nexpected ~p~ngot ~p", [Name, Expected, Got]),
                ct:fail({actor_differs, Name})
        end
    end, Rest).

%% Same commands. The owner does not append to stay alive, so a slow
%% store cannot insert an extra lease fact.
run_script(#{store := Store, cursor := Cursor}) ->
    {ok, Root} = start(Store, Cursor, ?ROOT, identity_supervisor),
    ok = sql_stream_store_actors:command(Root, {add, 5}),
    ok = sql_stream_store_actors:open_child(Root, ?CHILD_A, identity_edge, #{}),
    ok = sql_stream_store_actors:command(?CHILD_A, {add, 1}),
    ok = sql_stream_store_actors:open_child(Root, ?CHILD_B, identity_edge, #{}),
    ok = sql_stream_store_actors:open_child(Root, ?CHILD_C, identity_edge, #{}),
    ok = sql_stream_store_actors:command(?CHILD_C, {add, 7}),
    ok = sql_stream_store_actors:close_child(Root, ?CHILD_A),
    ok = poison(Store, ?CHILD_Q),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Root, ?CHILD_Q, identity_poison, #{}),
    kill(Root),
    wait_name(?ROOT),
    {ok, Root2} = start(Store, Cursor, ?ROOT, identity_supervisor),
    5 = sql_stream_store_actors:command(Root2, get),
    0 = sql_stream_store_actors:command(?CHILD_B, get),
    7 = sql_stream_store_actors:command(?CHILD_C, get),
    undefined = global:whereis_name(?CHILD_A),
    undefined = global:whereis_name(?CHILD_Q),
    Directory = directory(sql_stream_store_actors:directory(Root2)),
    {ok, {CursorVersion, _Position}} = sql_stream_store_actors_cursor:read_cursor(Cursor, ?ROOT),
    kill(Root2),
    wait_name(?ROOT),
    #{
        cursor_version => CursorVersion,
        directory => Directory,
        streams => #{
            ?ROOT => events(Store, ?ROOT),
            ?CHILD_A => events(Store, ?CHILD_A),
            ?CHILD_B => events(Store, ?CHILD_B),
            ?CHILD_Q => events(Store, ?CHILD_Q),
            <<"error:", ?CHILD_Q/binary>> => events(Store, <<"error:", ?CHILD_Q/binary>>),
            ?CHILD_C => events(Store, ?CHILD_C)
        }
    }.

start(Store, Cursor, Id, Module) ->
    sql_stream_store_actors:start_link(#{
        store => Store,
        cursor => Cursor,
        id => Id,
        module => Module,
        renew_ms => 0
    }).

poison(Store, Id) ->
    case sql_stream_store_actors_io:append_any(Store, Id, <<"state">>, #{<<"poison">> => true}) of
        {ok, _} ->
            ok;
        {error, _} = Error ->
            Error
    end.

directory(Map) ->
    maps:map(fun(_Id, Child) -> maps:get(status, Child) end, Map).

events(Store, Id) ->
    [normalize(Message) || Message <- read_all(Store, Id)].

normalize(Message) ->
    #{
        type => Message#stream_message.type,
        version => Message#stream_message.stream_version,
        created_utc => Message#stream_message.created_utc,
        body => body(Message#stream_message.json_data)
    }.

body(Json) when is_binary(Json) ->
    case json:decode(Json) of
        Map when is_map(Map) ->
            maps:without([<<"message_id">>, <<"position">>], Map);
        Other ->
            Other
    end;
body(Other) ->
    Other.

read_all(Store, Id) ->
    read_all(Store, Id, 0).

read_all(Store, Id, From) ->
    case sql_stream_store:read_stream_forwards(Store, Id, From, 256, true) of
        {ok, #read_stream_page{status = stream_not_found}} ->
            [];
        {ok, #read_stream_page{messages = Messages, is_end = true}} ->
            Messages;
        {ok, #read_stream_page{messages = Messages, is_end = false, next_stream_version = Next}} ->
            Messages ++ read_all(Store, Id, Next)
    end.

start_worlds() ->
    ok = utf8mb4_server(),
    Specs = [
        {in_memory, fun sql_stream_store_in_memory_fixture:start/0, fun sql_stream_store_in_memory_fixture:stop/1},
        {sqlite, fun sql_stream_store_sqlite_fixture:start/0, fun sql_stream_store_sqlite_fixture:stop/1},
        {postgres, fun sql_stream_store_postgres_fixture:start/0, fun sql_stream_store_postgres_fixture:stop/1},
        {mysql, fun sql_stream_store_mysql_fixture:start/0, fun sql_stream_store_mysql_fixture:stop/1},
        {mssql, fun sql_stream_store_mssql_fixture:start/0, fun sql_stream_store_mssql_fixture:stop/1}
    ],
    start_worlds(Specs, []).

start_worlds([], Acc) ->
    {ok, lists:reverse(Acc)};
start_worlds([{Name, Start, Stop} | Rest], Acc) ->
    case Start() of
        {ok, Fixture} ->
            ok = set_clock(Fixture),
            case cursor(Name, Fixture) of
                {ok, Cursor} ->
                    World = #{
                        name => Name,
                        store => maps:get(store, Fixture),
                        cursor => Cursor,
                        stop => Stop,
                        fixture => Fixture
                    },
                    start_worlds(Rest, [World | Acc]);
                {error, Reason} ->
                    _ = Stop(Fixture),
                    {error, Acc, {Name, Reason}}
            end;
        {error, Reason} ->
            {error, Acc, {Name, Reason}}
    end.

cursor(in_memory, _Fixture) ->
    {ok, Cursor} = sql_stream_store_actors_cursor_memory:start_link(),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    {ok, Cursor};
cursor(sqlite, Fixture) ->
    Path = maps:get(path, Fixture),
    Connect = fun() -> esqlite3:open(Path) end,
    start_cursor(sql_stream_store_actors_sqlite, #{connect => Connect});
cursor(postgres, Fixture) ->
    Database = maps:get(database, Fixture),
    Connect = fun() -> sql_stream_store_postgres_container:connect(Database) end,
    start_cursor(sql_stream_store_actors_postgres, #{
        connect => Connect,
        schema => schema(Fixture)
    });
cursor(mysql, Fixture) ->
    start_cursor(sql_stream_store_actors_mysql, #{connect => mysql_connect(maps:get(database, Fixture))});
cursor(mssql, Fixture) ->
    Database = maps:get(database, Fixture),
    Connect = fun() -> sql_stream_store_mssql_container:connect(Database) end,
    start_cursor(sql_stream_store_actors_mssql, #{
        connect => Connect,
        schema => schema(Fixture)
    }).

start_cursor(Mod, Opts) ->
    case Mod:start_link(Opts) of
        {ok, Cursor} ->
            case sql_stream_store_actors_cursor:ensure_schema(Cursor) of
                ok ->
                    {ok, Cursor};
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

schema(Fixture) ->
    case maps:get(schema, Fixture) of
        Schema when is_binary(Schema) ->
            Schema;
        Schema when is_list(Schema) ->
            list_to_binary(Schema)
    end.

mysql_connect(Database) ->
    Opts = lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ),
    fun() -> mysql:start_link(Opts) end.

utf8mb4_server() ->
    ok = sql_stream_store_mysql_container:ensure_started(),
    {ok, Conn} = mysql:start_link(sql_stream_store_mysql_container:connection_opts(undefined)),
    try
        ok = mysql:query(Conn, <<"SET GLOBAL character_set_server = utf8mb4">>),
        ok = mysql:query(Conn, <<"SET GLOBAL collation_server = utf8mb4_unicode_ci">>)
    after
        try mysql:stop(Conn) of
            _ -> ok
        catch
            _:_ -> ok
        end
    end.

set_clock(Fixture) ->
    Set = maps:get(set_utc_now, Fixture),
    Set(fun() -> ?CLOCK end).

stop_worlds(Worlds) ->
    lists:foreach(fun(#{stop := Stop, fixture := Fixture, store := Store}) ->
        try sql_stream_store:dispose(Store) of
            _ -> ok
        catch
            _:_ -> ok
        end,
        try Stop(Fixture) of
            _ -> ok
        catch
            _:_ -> ok
        end
    end, Worlds).

compile_support() ->
    Root = project_root(),
    Sibling = filename:join(filename:dirname(Root), "SQLStreamStore_erlang"),
    Out = filename:join([Root, "_build", "identity", "fixtures"]),
    ok = filelib:ensure_dir(filename:join(Out, "keep")),
    true = code:add_patha(Out),
    lists:foreach(fun(Rel) ->
        File = filename:join(Sibling, Rel),
        case compile:file(File, [debug_info, return, {outdir, Out}, nowarn_deprecated_function]) of
            {ok, _, _} ->
                ok;
            Error ->
                ct:fail({compile, File, Error})
        end
    end, [
        "apps/sql_stream_store_in_memory/test/sql_stream_store_in_memory_fixture.erl",
        "apps/sql_stream_store_sqlite/test/sql_stream_store_sqlite_fixture.erl",
        "apps/sql_stream_store_postgres/test/sql_stream_store_postgres_container.erl",
        "apps/sql_stream_store_postgres/test/sql_stream_store_postgres_fixture.erl",
        "apps/sql_stream_store_mysql/test/sql_stream_store_mysql_container.erl",
        "apps/sql_stream_store_mysql/test/sql_stream_store_mysql_fixture.erl",
        "apps/sql_stream_store_mssql/test/sql_stream_store_mssql_container.erl",
        "apps/sql_stream_store_mssql/test/sql_stream_store_mssql_fixture.erl"
    ]).

project_root() ->
    project_root(filename:absname("")).

project_root(Dir) ->
    case filelib:is_dir(filename:join(Dir, "apps")) andalso
        filelib:is_dir(filename:join(Dir, "identity_test")) of
        true ->
            Dir;
        false ->
            Parent = filename:dirname(Dir),
            true = Parent =/= Dir,
            project_root(Parent)
    end.

start_apps() ->
    lists:foreach(fun(App) ->
        {ok, _} = application:ensure_all_started(App)
    end, [
        sql_stream_store_actors,
        sql_stream_store_actors_postgres,
        sql_stream_store_actors_mysql,
        sql_stream_store_actors_sqlite,
        sql_stream_store_actors_mssql,
        sql_stream_store_in_memory,
        sql_stream_store_sqlite,
        sql_stream_store_postgres,
        sql_stream_store_mysql,
        sql_stream_store_mssql
    ]).

remove_containers() ->
    lists:foreach(fun(Mod) ->
        try Mod:remove_if_used() of
            _ -> ok
        catch
            _:_ -> ok
        end
    end, [
        sql_stream_store_postgres_container,
        sql_stream_store_mysql_container,
        sql_stream_store_mssql_container
    ]),
    %% `remove_if_used/0` no-ops unless this VM set its flag. A reused
    %% container, or a module loaded from another path, would stay.
    lists:foreach(fun(Name) ->
        os:cmd("docker rm -f " ++ Name ++ " >/dev/null 2>&1")
    end, [
        "sql-stream-store-tests-postgres",
        "sql-stream-store-tests-mysql",
        "sql-stream-store-tests-mssql"
    ]).

kill(Pid) when is_pid(Pid) ->
    unlink(Pid),
    Pids = collect([Pid], sets:from_list([self()]), []),
    lists:foreach(fun unregister_held/1, Pids),
    {Trappers, Others} = lists:partition(fun traps_exit/1, Pids),
    lists:foreach(fun(P) -> exit(P, kill) end, Trappers ++ Others),
    lists:foreach(fun wait_dead/1, Pids),
    lists:foreach(fun unregister_held/1, Pids),
    ok.

collect([], _Seen, Acc) ->
    Acc;
collect([Pid | Rest], Seen, Acc) ->
    case sets:is_element(Pid, Seen) orelse not is_pid(Pid) orelse not is_process_alive(Pid) of
        true ->
            collect(Rest, Seen, Acc);
        false ->
            Seen1 = sets:add_element(Pid, Seen),
            collect(links(Pid) ++ Rest, Seen1, [Pid | Acc])
    end.

traps_exit(Pid) ->
    case process_info(Pid, trap_exit) of
        {trap_exit, true} ->
            true;
        _ ->
            false
    end.

links(Pid) ->
    case process_info(Pid, links) of
        {links, Linked} ->
            [P || P <- Linked, is_pid(P)];
        _ ->
            []
    end.

unregister_held(Pid) ->
    lists:foreach(fun(Name) ->
        case global:whereis_name(Name) of
            Pid ->
                global:unregister_name(Name);
            _ ->
                ok
        end
    end, global:registered_names()).

wait_dead(Pid) ->
    wait(fun() -> not is_process_alive(Pid) end).

wait_name(Id) ->
    wait(fun() -> global:whereis_name(Id) =:= undefined end).

wait(Fun) ->
    wait(Fun, 50).

wait(Fun, 0) ->
    true = Fun();
wait(Fun, N) ->
    case Fun() of
        true ->
            true;
        false ->
            timer:sleep(20),
            wait(Fun, N - 1)
    end.

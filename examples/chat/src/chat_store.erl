%%%-------------------------------------------------------------------
%% @doc Start the store the server asked for, and the matching cursor.
%%
%% Encryption is the wrapper, not a second store. The cursor still uses
%% `connect`. It does not go through the wrapper. Plain and encrypted
%% do not share a database. A wrapped read of plaintext fails. A plain
%% read of an envelope is not a message.
%%
%% The container is removed when this process finishes. A volume keeps
%% the database, so the next start folds the same stream. SQLite has no
%% container. The file stays.
%% @end
%%%-------------------------------------------------------------------

-module(chat_store).

%% OTP 29 deprecates odbc. SQL Server still uses it.
-compile({nowarn_deprecated_function, [
    {odbc, connect, 2},
    {odbc, disconnect, 1},
    {odbc, sql_query, 2},
    {odbc, sql_query, 3}
]}).

-export([start/2, stop/1]).

-define(PG_IMAGE, "postgres:10.4-alpine").
-define(PG_NAME, "sql-stream-store-chat-postgres").
-define(PG_PORT, 5433).

-define(MY_IMAGE, "mysql:5.6").
-define(MY_NAME, "sql-stream-store-chat-mysql").
-define(MY_PORT, 3307).

-define(MS_IMAGE, "mcr.microsoft.com/mssql/server:2017-latest").
-define(MS_NAME, "sql-stream-store-chat-mssql").
-define(MS_PORT, 11434).
-define(MS_PASSWORD, "E@syP@ssw0rd").
-define(MS_DRIVER, "ODBC Driver 18 for SQL Server").

-spec start(postgres | mysql | sqlite | mssql, plain | encrypted) ->
    {ok, map()} | {error, term()}.
start(Dialect, Mode) ->
    try start_1(Dialect, Mode) of
        {ok, _} = Ok ->
            Ok
    catch
        Class:Reason:Stack ->
            remove_container(container_name(Dialect)),
            {error, {Class, Reason, Stack}}
    end.

-spec stop(map()) -> ok.
stop(#{store := Store} = World) ->
    _ = sql_stream_store:dispose(Store),
    remove_container(maps:get(container, World, undefined)),
    ok.

start_1(postgres, Mode) ->
    ok = apps([
        sql_stream_store_postgres,
        sql_stream_store_actors,
        sql_stream_store_actors_postgres
    ]),
    ok = ensure_container(?PG_NAME, [
        "-p", port_map(?PG_PORT, 5432),
        "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
        "-v", volume(?PG_NAME, "/var/lib/postgresql/data"),
        ?PG_IMAGE,
        "-N", "500"
    ]),
    ok = wait(60, fun pg_probe/0, "postgres"),
    Database = db_name(Mode),
    ok = pg_create_db(Database),
    Connect = pg_connect(Database),
    {ok, Pid} = sql_stream_store_postgres_store:start(#{
        connect => Connect,
        schema => <<"dbo">>,
        get_utc_now => utc_now()
    }),
    ok = sql_stream_store_postgres_store:create_schema_if_not_exists(Pid),
    EventStore = sql_stream_store:store(sql_stream_store_postgres_store, Pid),
    {ok, Cursor} = sql_stream_store_actors_postgres:start_link(#{
        connect => Connect,
        schema => <<"dbo">>
    }),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    {ok, Store} = maybe_wrap(EventStore, Mode, fun() ->
        sql_stream_store_crypto_postgres:start_link(#{
            connect => Connect,
            schema => <<"dbo">>
        })
    end, [sql_stream_store_crypto, sql_stream_store_crypto_postgres]),
    {ok, world(postgres, Mode, Store, Cursor, pg_where(Database))};
start_1(mysql, Mode) ->
    ok = apps([
        sql_stream_store_mysql,
        sql_stream_store_actors,
        sql_stream_store_actors_mysql
    ]),
    ok = ensure_container(?MY_NAME, [
        "-p", port_map(?MY_PORT, 3306),
        "-e", "MYSQL_ALLOW_EMPTY_PASSWORD=1",
        "-v", volume(?MY_NAME, "/var/lib/mysql"),
        ?MY_IMAGE
    ]),
    ok = wait(90, fun my_probe/0, "mysql"),
    Database = db_name(Mode),
    ok = my_create_db(Database),
    Connect = my_connect(Database),
    {ok, Pid} = sql_stream_store_mysql_store:start(#{
        connect => Connect,
        get_utc_now => utc_now()
    }),
    ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Pid),
    EventStore = sql_stream_store:store(sql_stream_store_mysql_store, Pid),
    {ok, Cursor} = sql_stream_store_actors_mysql:start_link(#{connect => Connect}),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    {ok, Store} = maybe_wrap(EventStore, Mode, fun() ->
        sql_stream_store_crypto_mysql:start_link(#{connect => Connect})
    end, [sql_stream_store_crypto, sql_stream_store_crypto_mysql]),
    {ok, world(mysql, Mode, Store, Cursor, my_where(Database))};
start_1(sqlite, Mode) ->
    ok = apps([
        sql_stream_store_sqlite,
        sql_stream_store_actors,
        sql_stream_store_actors_sqlite
    ]),
    Path = sqlite_path(Mode),
    ok = filelib:ensure_dir(Path),
    {ok, Pid} = sql_stream_store_sqlite_store:start(#{
        path => Path,
        get_utc_now => utc_now()
    }),
    ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(Pid),
    EventStore = sql_stream_store:store(sql_stream_store_sqlite_store, Pid),
    Connect = fun() -> esqlite3:open(Path) end,
    {ok, Cursor} = sql_stream_store_actors_sqlite:start_link(#{connect => Connect}),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    {ok, Store} = maybe_wrap(EventStore, Mode, fun() ->
        sql_stream_store_crypto_sqlite:start_link(#{file => Path})
    end, [sql_stream_store_crypto, sql_stream_store_crypto_sqlite]),
    {ok, world(sqlite, Mode, Store, Cursor, Path)};
start_1(mssql, Mode) ->
    ok = apps([odbc, sql_stream_store_mssql, sql_stream_store_actors, sql_stream_store_actors_mssql]),
    ok = ensure_container(?MS_NAME, [
        "-p", port_map(?MS_PORT, 1433),
        "-e", "ACCEPT_EULA=Y",
        "-e", "SA_PASSWORD=" ++ ?MS_PASSWORD,
        "-v", volume(?MS_NAME, "/var/opt/mssql"),
        ?MS_IMAGE
    ]),
    ok = wait(180, fun ms_probe/0, "sql server"),
    Database = db_name(Mode),
    ok = ms_create_db(Database),
    Connect = ms_connect(Database),
    {ok, Pid} = sql_stream_store_mssql_store:start(#{
        connect => Connect,
        schema => <<"dbo">>,
        get_utc_now => utc_now()
    }),
    ok = sql_stream_store_mssql_store:create_schema_if_not_exists(Pid),
    EventStore = sql_stream_store:store(sql_stream_store_mssql_store, Pid),
    {ok, Cursor} = sql_stream_store_actors_mssql:start_link(#{
        connect => Connect,
        schema => <<"dbo">>
    }),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    {ok, Store} = maybe_wrap(EventStore, Mode, fun() ->
        sql_stream_store_crypto_mssql:start_link(#{connect => Connect})
    end, [sql_stream_store_crypto, sql_stream_store_crypto_mssql]),
    {ok, world(mssql, Mode, Store, Cursor, ms_where(Database))}.

world(Dialect, Mode, Store, Cursor, Where) ->
    #{
        dialect => Dialect,
        mode => Mode,
        encrypted => Mode =:= encrypted,
        store => Store,
        cursor => Cursor,
        where => Where,
        container => container_name(Dialect)
    }.

container_name(postgres) -> ?PG_NAME;
container_name(mysql) -> ?MY_NAME;
container_name(mssql) -> ?MS_NAME;
container_name(sqlite) -> undefined.

volume(Name, Path) ->
    Name ++ ":" ++ Path.

maybe_wrap(EventStore, plain, _Keys, _Apps) ->
    {ok, EventStore};
maybe_wrap(EventStore, encrypted, Keys, Apps) ->
    ok = apps(Apps),
    {ok, KeyHandle} = Keys(),
    {ok, Store} = sql_stream_store_crypto:start_link(EventStore, #{keys => KeyHandle}),
    ok = sql_stream_store_crypto:ensure_schema(Store),
    {ok, Store}.

apps(Apps) ->
    lists:foreach(fun(App) ->
        case application:ensure_all_started(App) of
            {ok, _} ->
                ok;
            {error, Reason} ->
                error({App, Reason})
        end
    end, Apps).

utc_now() ->
    fun() -> erlang:system_time(microsecond) end.

db_name(plain) ->
    "chat";
db_name(encrypted) ->
    "chat_enc".

sqlite_path(Mode) ->
    Home = case os:getenv("CHAT_HOME") of
        false ->
            filename:absname("");
        Dir ->
            Dir
    end,
    Name = case Mode of
        plain -> "chat.sqlite";
        encrypted -> "chat_enc.sqlite"
    end,
    filename:join([Home, "data", Name]).

pg_where(Database) ->
    io_lib:format("database ~s on 127.0.0.1:~b", [Database, ?PG_PORT]).

my_where(Database) ->
    io_lib:format("database ~s on 127.0.0.1:~b", [Database, ?MY_PORT]).

ms_where(Database) ->
    io_lib:format("database ~s on 127.0.0.1:~b", [Database, ?MS_PORT]).

port_map(Host, Container) ->
    integer_to_list(Host) ++ ":" ++ integer_to_list(Container).

%% A stopped container is started again. Exit removes it. The volume
%% is not removed, so the next create folds the same database.
ensure_container(Name, RunArgs) ->
    case container_state(Name) of
        running ->
            ok;
        stopped ->
            io:format("starting ~s~n", [Name]),
            {ok, _} = docker(["start", Name]),
            ok;
        missing ->
            io:format("creating ~s~n", [Name]),
            {ok, _} = docker(["run", "-d", "--name", Name | RunArgs]),
            ok
    end.

remove_container(undefined) ->
    ok;
remove_container(Name) when is_list(Name) ->
    try docker(["rm", "-f", Name]) of
        _ -> ok
    catch
        _:_ -> ok
    end.

container_state(Name) ->
    case docker(["inspect", "-f", "{{.State.Running}}", Name]) of
        {ok, <<"true">>} ->
            running;
        {ok, <<"false">>} ->
            stopped;
        {error, _} ->
            missing
    end.

docker(Args) ->
    Exe = os:find_executable("docker"),
    true = is_list(Exe),
    Port = open_port({spawn_executable, Exe}, [
        {args, Args},
        binary,
        exit_status,
        stderr_to_stdout,
        eof
    ]),
    docker_collect(Port, []).

docker_collect(Port, Acc) ->
    receive
        {Port, {data, Bin}} ->
            docker_collect(Port, [Bin | Acc]);
        {Port, eof} ->
            docker_collect(Port, Acc);
        {Port, {exit_status, 0}} ->
            {ok, string:trim(iolist_to_binary(lists:reverse(Acc)))};
        {Port, {exit_status, Code}} ->
            Output = string:trim(iolist_to_binary(lists:reverse(Acc))),
            error({docker, Code, Output})
    after 600000 ->
        error({docker, timeout})
    end.

wait(0, _Probe, What) ->
    error({not_ready, What});
wait(Left, Probe, What) ->
    case isolate(Probe) of
        ok ->
            ok;
        {error, _Reason} when Left > 1 ->
            case Left rem 5 of
                0 ->
                    io:format("waiting for ~s~n", [What]);
                _ ->
                    ok
            end,
            timer:sleep(1000),
            wait(Left - 1, Probe, What);
        {error, Reason} ->
            error({not_ready, What, Reason})
    end.

%% A driver that exits the caller must not take the server down.
isolate(Fun) ->
    Parent = self(),
    Ref = make_ref(),
    Pid = spawn(fun() ->
        Result = try Fun() of
            ok -> ok;
            {error, Reason} -> {error, Reason};
            Other -> {error, Other}
        catch
            Class:Reason -> {error, {Class, Reason}}
        end,
        Parent ! {Ref, Result}
    end),
    Mon = monitor(process, Pid),
    receive
        {Ref, Result} ->
            demonitor(Mon, [flush]),
            Result;
        {'DOWN', Mon, process, Pid, Reason} ->
            {error, Reason}
    after 8000 ->
        exit(Pid, kill),
        {error, timeout}
    end.

pg_probe() ->
    pg_with("postgres", fun(Conn) ->
        epgsql:close(Conn),
        ok
    end).

pg_create_db(Name) ->
    pg_with("postgres", fun(Conn) ->
        try
            case epgsql:equery(Conn, "SELECT 1 FROM pg_database WHERE datname = $1", [Name]) of
                {ok, _, []} ->
                    sql_ok(epgsql:squery(Conn, "CREATE DATABASE " ++ Name));
                {ok, _, [_]} ->
                    ok;
                Other ->
                    error({create_database, Other})
            end
        after
            epgsql:close(Conn)
        end
    end).

pg_with(Database, Fun) ->
    case epgsql:connect(pg_opts(Database)) of
        {ok, Conn} ->
            Fun(Conn);
        {error, Reason} ->
            {error, Reason}
    end.

pg_connect(Database) ->
    fun() -> epgsql:connect(pg_opts(Database)) end.

pg_opts(Database) ->
    #{
        host => "127.0.0.1",
        username => "postgres",
        database => Database,
        port => ?PG_PORT,
        timeout => 15000
    }.

my_probe() ->
    my_with(undefined, fun(Conn) ->
        mysql:stop(Conn),
        ok
    end).

my_create_db(Name) ->
    my_with(undefined, fun(Conn) ->
        try
            ok = mysql:query(Conn, "SET GLOBAL character_set_server = utf8mb4"),
            ok = mysql:query(Conn, "SET GLOBAL collation_server = utf8mb4_unicode_ci"),
            Query =
                "CREATE DATABASE IF NOT EXISTS `" ++ Name ++
                "` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
            ok = mysql:query(Conn, Query),
            ok
        after
            mysql:stop(Conn)
        end
    end).

my_with(Database, Fun) ->
    case mysql:start_link(my_opts(Database)) of
        {ok, Conn} ->
            Fun(Conn);
        {error, Reason} ->
            {error, Reason}
    end.

my_connect(Database) ->
    Opts = my_opts(Database),
    fun() -> mysql:start_link(Opts) end.

my_opts(undefined) ->
    [
        {host, "127.0.0.1"},
        {port, ?MY_PORT},
        {user, "root"},
        {password, ""},
        {connect_timeout, 5000},
        {query_timeout, 120000}
    ];
my_opts(Database) ->
    [{database, Database} | my_opts(undefined)].

ms_probe() ->
    ms_with("master", fun(Conn) ->
        odbc:disconnect(Conn),
        ok
    end).

ms_create_db(Name) ->
    ms_with("master", fun(Conn) ->
        try
            Select = "SELECT name FROM sys.databases WHERE name = '" ++ Name ++ "'",
            case odbc:sql_query(Conn, Select) of
                {selected, _, []} ->
                    Bracket = "[" ++ Name ++ "]",
                    Sql =
                        "CREATE DATABASE " ++ Bracket ++ "\n" ++
                        "ALTER DATABASE " ++ Bracket ++ " SET SINGLE_USER\n" ++
                        "ALTER DATABASE " ++ Bracket ++ " SET COMPATIBILITY_LEVEL=110\n" ++
                        "ALTER DATABASE " ++ Bracket ++ " SET MULTI_USER",
                    sql_ok(odbc:sql_query(Conn, Sql));
                {selected, _, [_]} ->
                    ok;
                Other ->
                    error({create_database, Other})
            end
        after
            odbc:disconnect(Conn)
        end
    end).

ms_with(Database, Fun) ->
    case odbc:connect(ms_string(Database), ms_opts()) of
        {ok, Conn} ->
            Fun(Conn);
        {error, Reason} ->
            {error, Reason}
    end.

ms_connect(Database) ->
    String = ms_string(Database),
    Opts = ms_opts(),
    fun() -> odbc:connect(String, Opts) end.

ms_string(Database) ->
    "Driver={" ++ ?MS_DRIVER ++ "};Server=127.0.0.1," ++
        integer_to_list(?MS_PORT) ++ ";Uid=sa;Pwd={" ++ ?MS_PASSWORD ++ "};" ++
        "Database={" ++ Database ++ "};Encrypt=no".

ms_opts() ->
    [
        {timeout, 30000},
        {extended_errors, on},
        {max_long_column_size, 100000}
    ].

sql_ok(ok) ->
    ok;
sql_ok({ok, _}) ->
    ok;
sql_ok({ok, _, _}) ->
    ok;
sql_ok({updated, _}) ->
    ok;
sql_ok(Results) when is_list(Results) ->
    case lists:all(fun is_sql_ok/1, Results) of
        true ->
            ok;
        false ->
            error({sql, Results})
    end;
sql_ok(Other) ->
    error({sql, Other}).

is_sql_ok(ok) -> true;
is_sql_ok({ok, _}) -> true;
is_sql_ok({ok, _, _}) -> true;
is_sql_ok({updated, _}) -> true;
is_sql_ok(_) -> false.

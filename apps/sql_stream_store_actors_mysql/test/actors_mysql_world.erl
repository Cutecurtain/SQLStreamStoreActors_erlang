%%%-------------------------------------------------------------------
%% @doc Actor cases against the sibling MySQL fixture.
%% @end
%%%-------------------------------------------------------------------

-module(actors_mysql_world).

-export([plain/0]).

plain() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_mysql),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    ok = sql_stream_store_mysql_container:ensure_started(),
    ok = utf8mb4_server(),
    {ok, Fixture} = sql_stream_store_mysql_fixture:start(),
    try
        Database = maps:get(database, Fixture),
        Connect = connect_fun(Database),
        {ok, Cursor} = sql_stream_store_actors_mysql:start_link(#{connect => Connect}),
        ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
        {store, _, Pid} = Store = maps:get(store, Fixture),
        #{
            store => Store,
            cursor => Cursor,
            pid => Pid,
            fixture => Fixture,
            stop => fun stop/1
        }
    catch
        Class:Reason:Stack ->
            _ = sql_stream_store_mysql_fixture:stop(Fixture),
            erlang:raise(Class, Reason, Stack)
    end.

stop(#{fixture := Fixture}) ->
    sql_stream_store_mysql_fixture:stop(Fixture).

utf8mb4_server() ->
    {ok, Conn} = mysql:start_link(sql_stream_store_mysql_container:connection_opts(undefined)),
    try
        ok = mysql:query(Conn, <<"SET GLOBAL character_set_server = utf8mb4">>),
        ok = mysql:query(Conn, <<"SET GLOBAL collation_server = utf8mb4_unicode_ci">>)
    after
        _ = mysql:stop(Conn)
    end.

connect_fun(Database) ->
    Opts = lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ),
    fun() -> mysql:start_link(Opts) end.

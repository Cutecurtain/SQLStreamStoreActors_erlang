%%%-------------------------------------------------------------------
%% @doc Actor cases against the sibling SQL Server fixture.
%% @end
%%%-------------------------------------------------------------------

-module(actors_mssql_world).

-export([plain/0]).

plain() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_mssql),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    {ok, Fixture} = sql_stream_store_mssql_fixture:start(),
    try
        Database = maps:get(database, Fixture),
        Schema = list_to_binary(maps:get(schema, Fixture)),
        Connect = fun() -> sql_stream_store_mssql_container:connect(Database) end,
        {ok, Cursor} = sql_stream_store_actors_mssql:start_link(#{
            connect => Connect,
            schema => Schema
        }),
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
            _ = sql_stream_store_mssql_fixture:stop(Fixture),
            erlang:raise(Class, Reason, Stack)
    end.

stop(#{fixture := Fixture}) ->
    sql_stream_store_mssql_fixture:stop(Fixture).

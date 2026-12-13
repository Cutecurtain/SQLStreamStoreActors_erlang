%%%-------------------------------------------------------------------
%% @doc Point the shared actor suite at SQL Server. The cursor suite
%% builds its own fixture and ignores this.
%% @end
%%%-------------------------------------------------------------------

-module(actors_mssql_hook).

-export([id/1, init/2, pre_init_per_testcase/4, post_end_per_testcase/5, terminate/2]).

id(_) ->
    ?MODULE.

init(_, _) ->
    {ok, undefined}.

pre_init_per_testcase(actors_SUITE, _Case, Config, State) ->
    ok = actors_ct:set_world(fun actors_mssql_world:plain/0),
    {Config, State};
pre_init_per_testcase(_Suite, _Case, Config, State) ->
    {Config, State}.

post_end_per_testcase(_Suite, _Case, _Config, Return, State) ->
    ok = actors_ct:set_world(undefined),
    {Return, State}.

terminate(_Id, State) ->
    remove_container(sql_stream_store_mssql_container, "sql-stream-store-tests-mssql"),
    State.

remove_container(Mod, Name) ->
    try Mod:remove_if_used() of
        _ -> ok
    catch
        _:_ -> ok
    end,
    os:cmd("docker rm -f " ++ Name ++ " >/dev/null 2>&1"),
    ok.

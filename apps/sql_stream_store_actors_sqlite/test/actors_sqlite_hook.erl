%%%-------------------------------------------------------------------
%% @doc Point the shared actor suite at this app's world.
%% @end
%%%-------------------------------------------------------------------

-module(actors_sqlite_hook).

-export([id/1, init/2, pre_init_per_testcase/4, post_end_per_testcase/5, terminate/1]).

id(_) ->
    ?MODULE.

init(_, _) ->
    {ok, undefined}.

pre_init_per_testcase(actors_SUITE, _Case, Config, State) ->
    ok = actors_ct:set_world(fun actors_sqlite_world:plain/0),
    {Config, State};
pre_init_per_testcase(wrapper_actors_SUITE, _Case, Config, State) ->
    ok = actors_ct:set_world(fun actors_sqlite_world:wrapped/0),
    {Config, State};
pre_init_per_testcase(_Suite, _Case, Config, State) ->
    {Config, State}.

post_end_per_testcase(_Suite, _Case, _Config, Return, State) ->
    ok = actors_ct:set_world(undefined),
    {Return, State}.

terminate(_) ->
    ok.

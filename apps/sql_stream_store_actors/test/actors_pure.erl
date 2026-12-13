%%%-------------------------------------------------------------------
%% @doc Supervisor with no domain fold. Directory reads are the only
%% forward reads of its stream.
%% @end
%%%-------------------------------------------------------------------

-module(actors_pure).

-export([kind/0, init/1]).

kind() ->
    supervisor.

init(_Args) ->
    {ok, []}.

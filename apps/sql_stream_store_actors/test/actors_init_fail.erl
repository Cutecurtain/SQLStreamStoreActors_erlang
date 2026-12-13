%%%-------------------------------------------------------------------
%% @doc Init raises. The supervisor must not exit.
%% @end
%%%-------------------------------------------------------------------

-module(actors_init_fail).

-export([kind/0, init/1]).

kind() ->
    edge.

init(_Args) ->
    error(init_boom).

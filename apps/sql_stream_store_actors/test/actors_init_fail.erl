%%%-------------------------------------------------------------------
%% @doc Init raises. The supervisor must not exit.
%% @end
%%%-------------------------------------------------------------------

-module(actors_init_fail).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2]).

init(_Args) ->
    error(init_boom).

%% Required by the behaviour. Init fails before this runs.
handle_event(_Event, State) ->
    State.

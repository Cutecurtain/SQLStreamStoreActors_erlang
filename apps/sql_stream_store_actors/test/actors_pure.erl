%%%-------------------------------------------------------------------
%% @doc Supervisor with no domain handler. Directory reads are the only
%% forward reads of its stream.
%% @end
%%%-------------------------------------------------------------------

-module(actors_pure).

-behaviour(sql_stream_store_actors_supervisor).

-export([init/1]).

init(_Args) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 60}, []}}.

%%%-------------------------------------------------------------------
%% @doc Supervisor whose init returns flags and a child list.
%% @end
%%%-------------------------------------------------------------------

-module(actors_flags).

-behaviour(sql_stream_store_actors_supervisor).

-export([init/1]).

init(#{flags := Flags} = Args) ->
    {ok, {Flags, maps:get(children, Args, [])}};
init(Flags) when is_map(Flags) ->
    {ok, {Flags, []}}.

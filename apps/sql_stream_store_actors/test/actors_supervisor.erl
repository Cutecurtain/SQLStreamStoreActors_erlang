%%%-------------------------------------------------------------------
%% @doc Supervisor callback. State, when written, stays on this stream.
%% @end
%%%-------------------------------------------------------------------

-module(actors_supervisor).

-behaviour(sql_stream_store_actors_supervisor).

-export([init/1, handle_event/2, handle_call/3]).

init(_Args) ->
    {ok, 0}.

handle_event({_, #{<<"n">> := N}}, _) ->
    N;
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, N) ->
    {reply, N, []};
handle_call({add, D}, _From, N) when is_integer(D) ->
    {reply, ok, [{<<"n">>, #{<<"n">> => N + D}}]}.

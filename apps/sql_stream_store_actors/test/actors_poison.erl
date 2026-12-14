%%%-------------------------------------------------------------------
%% @doc handle_event raises on a poison body. Init succeeds.
%% @end
%%%-------------------------------------------------------------------

-module(actors_poison).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3]).

init(_Args) ->
    {ok, 0}.

handle_event({_, #{<<"poison">> := true}}, _) ->
    error(poison_fold);
handle_event({_, #{<<"n">> := N}}, _) ->
    N;
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, N) ->
    {reply, N, []}.

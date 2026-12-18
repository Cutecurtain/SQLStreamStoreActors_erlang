%%%-------------------------------------------------------------------
%% @doc Edge whose `code_change/3` fails unless Extra is `test_upgrade`.
%% A library patch must not call it.
%% @end
%%%-------------------------------------------------------------------

-module(actors_upgrade).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3, code_change/3]).

init(_) ->
    {ok, 0}.

handle_event({<<"upgraded">>, #{<<"n">> := N}}, _) ->
    {upgraded, N};
handle_event({_, #{<<"n">> := N}}, _) ->
    N;
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, N) ->
    {reply, N, []};
handle_call({add, D}, _From, N) when is_integer(D) ->
    {reply, ok, [{<<"n">>, #{<<"n">> => N + D}}]}.

code_change(_Old, N, test_upgrade) ->
    {ok, [{<<"upgraded">>, #{<<"n">> => N}}]};
code_change(_Old, _State, _Extra) ->
    {error, user_code_change}.

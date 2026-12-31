%%%-------------------------------------------------------------------
%% @doc Handler whose state depends on event order.
%% @end
%%%-------------------------------------------------------------------

-module(actors_order).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3]).

init(_) ->
    {ok, []}.

handle_event({<<"tok">>, #{<<"t">> := Token}}, State) when is_list(State) ->
    State ++ [Token];
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, State) ->
    {reply, State, []};
handle_call({push, Tokens}, _From, _State) when is_list(Tokens) ->
    {reply, ok, [{<<"tok">>, #{<<"t">> => Token}} || Token <- Tokens]}.

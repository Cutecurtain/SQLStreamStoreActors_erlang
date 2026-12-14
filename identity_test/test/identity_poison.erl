-module(identity_poison).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3]).

init(_) ->
    {ok, 0}.

handle_event({_, #{<<"poison">> := true}}, _) ->
    error(poison_fold);
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, N) ->
    {reply, N, []}.

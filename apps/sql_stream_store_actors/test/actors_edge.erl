%%%-------------------------------------------------------------------
%% @doc Edge callback for the in-memory cases.
%% @end
%%%-------------------------------------------------------------------

-module(actors_edge).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3, code_change/3]).

init(Args) when is_map(Args) ->
    {ok, maps:get(<<"n">>, Args, 0)};
init(_) ->
    {ok, 0}.

handle_event({_, #{<<"poison">> := true}}, _) ->
    error(poison);
handle_event({<<"upgraded">>, #{<<"n">> := N}}, _) ->
    {upgraded, N};
handle_event({_, #{<<"n">> := N}}, _) ->
    N;
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, N) ->
    {reply, N, []};
handle_call({add, D}, _From, N) when is_integer(D) ->
    {reply, ok, [{<<"n">>, #{<<"n">> => N + D}}]};
handle_call(block, _From, N) ->
    receive
        continue ->
            {reply, N, [{<<"n">>, #{<<"n">> => N}}]}
    end.

%% A fact, or none. `handle_event/2` applies it. Not a new state.
code_change(_Old, N, test_upgrade) ->
    {ok, [{<<"upgraded">>, #{<<"n">> => N}}]};
code_change(_Old, _State, _Extra) ->
    {ok, []}.

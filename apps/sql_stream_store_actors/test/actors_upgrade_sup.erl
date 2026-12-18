%%%-------------------------------------------------------------------
%% @doc Supervisor with a shell. `code_change/3` is exported and would
%% fail. The behaviour does not call it. A code change writes nothing.
%% @end
%%%-------------------------------------------------------------------

-module(actors_upgrade_sup).

-behaviour(sql_stream_store_actors_supervisor).

-export([init/1, handle_event/2, handle_call/3, code_change/3]).

init(_Args) ->
    {ok, {#{strategy => one_for_one, intensity => 1, period => 5}, []}}.

handle_event({<<"upgraded">>, #{<<"n">> := N}}, _) ->
    {upgraded, N};
handle_event({_, #{<<"n">> := N}}, _) ->
    N;
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, N) ->
    {reply, count(N), []};
handle_call({add, D}, _From, N) when is_integer(D) ->
    {reply, ok, [{<<"n">>, #{<<"n">> => count(N) + D}}]}.

code_change(_Old, N, test_upgrade) ->
    {ok, [{<<"upgraded">>, #{<<"n">> => count(N)}}]};
code_change(_Old, _State, _Extra) ->
    {error, user_code_change}.

count(N) when is_integer(N) ->
    N;
count(_) ->
    0.

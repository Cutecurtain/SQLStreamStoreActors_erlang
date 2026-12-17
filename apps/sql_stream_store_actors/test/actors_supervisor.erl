%%%-------------------------------------------------------------------
%% @doc Supervisor callback. State, when written, stays on this stream.
%% @end
%%%-------------------------------------------------------------------

-module(actors_supervisor).

-behaviour(sql_stream_store_actors_supervisor).

-export([init/1, handle_event/2, handle_call/3]).

init(_Args) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 60}, []}}.

handle_event({_, #{<<"n">> := N}}, _) ->
    N;
handle_event({_, _}, State) ->
    State.

%% The domain seed is the start args, not `init/1`. `init/1` is the
%% supervisor flags. A missing count is 0.
handle_call(get, _From, N) ->
    {reply, count(N), []};
handle_call({add, D}, _From, N) when is_integer(D) ->
    {reply, ok, [{<<"n">>, #{<<"n">> => count(N) + D}}]}.

count(N) when is_integer(N) ->
    N;
count(_) ->
    0.

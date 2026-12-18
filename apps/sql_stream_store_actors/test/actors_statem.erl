%%%-------------------------------------------------------------------
%% @doc gen_statem callback. A code-change fact can rename the state.
%% @end
%%%-------------------------------------------------------------------

-module(actors_statem).

-behaviour(sql_stream_store_actors_gen_statem).

-export([
    callback_mode/0,
    init/1,
    handle_event/2,
    idle/3,
    code_change/4
]).

callback_mode() ->
    state_functions.

init(_Args) ->
    {ok, idle, 0}.

handle_event({<<"upgraded">>, #{<<"n">> := N}}, _) ->
    {moved, {upgraded, N}};
handle_event({<<"n">>, #{<<"n">> := N}}, {Name, _Data}) ->
    {Name, N};
handle_event({_, _}, State) ->
    State.

idle({call, _From}, get, N) ->
    {keep_state, N, []};
idle({call, _From}, {add, D}, N) when is_integer(D) ->
    {keep_state, ok, [{<<"n">>, #{<<"n">> => N + D}}]}.

%% A fact, or none. The name comes back from `handle_event/2`.
code_change(_Old, _Name, N, test_upgrade) ->
    {ok, [{<<"upgraded">>, #{<<"n">> => N}}]};
code_change(_Old, _Name, _Data, _Extra) ->
    {ok, []}.

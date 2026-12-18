%%%-------------------------------------------------------------------
%% @doc gen_statem whose `code_change/4` fails unless Extra is
%% `test_upgrade`. A library patch must not call it.
%% @end
%%%-------------------------------------------------------------------

-module(actors_upgrade_statem).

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

init(_) ->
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

code_change(_Old, _Name, N, test_upgrade) ->
    {ok, [{<<"upgraded">>, #{<<"n">> => N}}]};
code_change(_Old, _Name, _Data, _Extra) ->
    {error, user_code_change}.

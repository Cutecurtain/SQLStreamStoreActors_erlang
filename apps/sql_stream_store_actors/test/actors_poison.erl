%%%-------------------------------------------------------------------
%% @doc Fold raises on a poison marker. Init succeeds.
%% @end
%%%-------------------------------------------------------------------

-module(actors_poison).

-export([kind/0, init/1, fold/2, handle_command/2]).

kind() ->
    edge.

init(_Args) ->
    {ok, 0}.

fold(#{<<"poison">> := true}, _State) ->
    error(poison_fold);
fold(#{<<"n">> := N}, _State) ->
    N;
fold(_Body, State) ->
    State.

handle_command(get, N) ->
    {reply, N, []}.

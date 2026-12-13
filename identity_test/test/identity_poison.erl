-module(identity_poison).

-export([kind/0, init/1, fold/2, handle_command/2]).

kind() ->
    edge.

init(_) ->
    {ok, 0}.

fold(#{<<"poison">> := true}, _State) ->
    error(poison_fold);
fold(_Body, State) ->
    State.

handle_command(get, N) ->
    {reply, N, []}.

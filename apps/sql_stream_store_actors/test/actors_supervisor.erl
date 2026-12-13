%%%-------------------------------------------------------------------
%% @doc Supervisor callback. State, when written, stays on this stream.
%% @end
%%%-------------------------------------------------------------------

-module(actors_supervisor).

-export([kind/0, init/1, fold/2, handle_command/2]).

kind() ->
    supervisor.

init(_Args) ->
    {ok, 0}.

fold(#{<<"n">> := N}, _State) ->
    N;
fold(_Body, State) ->
    State.

handle_command(get, N) ->
    {reply, N, []};
handle_command({add, D}, N) when is_integer(D) ->
    {reply, ok, [#{<<"n">> => N + D}]}.

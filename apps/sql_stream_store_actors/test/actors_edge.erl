%%%-------------------------------------------------------------------
%% @doc Edge callback for the in-memory cases.
%% @end
%%%-------------------------------------------------------------------

-module(actors_edge).

-export([kind/0, init/1, fold/2, handle_command/2]).

kind() ->
    edge.

init(Args) when is_map(Args) ->
    {ok, maps:get(<<"n">>, Args, 0)};
init(_) ->
    {ok, 0}.

fold(#{<<"poison">> := true}, _State) ->
    error(poison);
fold(#{<<"n">> := N}, _State) ->
    N;
fold(_Body, State) ->
    State.

handle_command(get, N) ->
    {reply, N, []};
handle_command({add, D}, N) when is_integer(D) ->
    {reply, ok, [#{<<"n">> => N + D}]};
handle_command(block, N) ->
    receive
        continue ->
            {reply, N, [#{<<"n">> => N}]}
    end.

%%%-------------------------------------------------------------------
%% @doc The lobby. One stream. The fold is the history.
%%
%% `init/1` returns an empty list. Those args are not the messages.
%% A restart calls `init/1` again and then `fold/2` for every `state`
%% event. Claims and renewals are on the same stream. They are not
%% `state`, so they are not messages.
%%
%% Typing is not a command. It is not written.
%% @end
%%%-------------------------------------------------------------------

-module(chat_room).

-export([init/1, fold/2, handle_command/2]).

init(_Args) ->
    {ok, []}.

fold(#{<<"from">> := From, <<"text">> := Text}, History)
  when is_binary(From), is_binary(Text), is_list(History) ->
    History ++ [{From, Text}].

handle_command(history, History) ->
    {reply, History, []};
handle_command({say, From, Text}, _History)
  when is_binary(From), is_binary(Text), From =/= <<>>, Text =/= <<>> ->
    {reply, ok, [#{<<"from">> => From, <<"text">> => Text}]};
handle_command(_Command, _History) ->
    {reply, {error, bad_command}, []}.

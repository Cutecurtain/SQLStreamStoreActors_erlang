%%%-------------------------------------------------------------------
%% @doc The lobby. One stream. The history is the handler.
%%
%% `init/1` returns an empty list. Those args are not the messages.
%% It is not written. A restart calls `init/1` again, then
%% `handle_event/2`. It does not pass the old history in.
%%
%% A sent line is a `<<"said">>` fact, not a `state` event. The body
%% is `#{<<"from">> => From, <<"text">> => Text}`. Claims and
%% renewals are not delivered to this callback. They are not messages.
%%
%% `handle_call/3` returns facts. It does not reply itself and does
%% not return a new history.
%%
%% Typing is not a command. It is not written.
%% @end
%%%-------------------------------------------------------------------

-module(chat_room).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3]).

init(_Args) ->
    {ok, []}.

handle_event({<<"said">>, #{<<"from">> := From, <<"text">> := Text}}, History)
  when is_binary(From), is_binary(Text), is_list(History) ->
    History ++ [{From, Text}];
handle_event({_, _}, History) ->
    History.

handle_call(history, _From, History) ->
    {reply, History, []};
handle_call({say, From, Text}, _From, _History)
  when is_binary(From), is_binary(Text), From =/= <<>>, Text =/= <<>> ->
    {reply, ok, [{<<"said">>, #{<<"from">> => From, <<"text">> => Text}}]};
handle_call(_Command, _From, _History) ->
    {reply, {error, bad_command}, []}.

%%%-------------------------------------------------------------------
%% @doc The room. One child stream. The history is the handler.
%%
%% `init/1` returns an empty list. Those args are not the messages.
%% It is not written. A restart calls `init/1` again, then
%% `handle_event/2`. It does not pass the old history in.
%%
%% Chat facts are caller-chosen types, not `state` events. A sent line
%% is `<<"said">>`, body `#{<<"from">> => From, <<"text">> => Text}`.
%% Joining is `<<"joined">>`, leaving is `<<"left">>`, starting to
%% write is `<<"typing">>`, stopping is `<<"idle">>`. Those four bodies
%% are `#{<<"from">> => Name}`. Claims and renewals are not delivered
%% to this callback. They are not chat events.
%%
%% `handle_call/3` returns facts. It does not reply itself and does
%% not return a new history.
%% @end
%%%-------------------------------------------------------------------

-module(chat_room).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3]).

init(_Args) ->
    {ok, []}.

handle_event({<<"said">>, #{<<"from">> := From, <<"text">> := Text}}, History)
  when is_binary(From), is_binary(Text), is_list(History) ->
    History ++ [{said, From, Text}];
handle_event({<<"joined">>, #{<<"from">> := Name}}, History)
  when is_binary(Name), is_list(History) ->
    History ++ [{joined, Name}];
handle_event({<<"left">>, #{<<"from">> := Name}}, History)
  when is_binary(Name), is_list(History) ->
    History ++ [{left, Name}];
handle_event({<<"typing">>, #{<<"from">> := Name}}, History)
  when is_binary(Name), is_list(History) ->
    History ++ [{typing, Name}];
handle_event({<<"idle">>, #{<<"from">> := Name}}, History)
  when is_binary(Name), is_list(History) ->
    History ++ [{idle, Name}];
handle_event({_, _}, History) ->
    History.

handle_call(history, _From, History) ->
    {reply, History, []};
handle_call({say, From, Text}, _From, _History)
  when is_binary(From), is_binary(Text), From =/= <<>>, Text =/= <<>> ->
    {reply, ok, [{<<"said">>, person(From, Text)}]};
handle_call({join, Name}, _From, _History) when is_binary(Name), Name =/= <<>> ->
    {reply, ok, [{<<"joined">>, person(Name)}]};
handle_call({leave, Name}, _From, _History) when is_binary(Name), Name =/= <<>> ->
    {reply, ok, [{<<"left">>, person(Name)}]};
handle_call({typing, Name}, _From, _History) when is_binary(Name), Name =/= <<>> ->
    {reply, ok, [{<<"typing">>, person(Name)}]};
handle_call({idle, Name}, _From, _History) when is_binary(Name), Name =/= <<>> ->
    {reply, ok, [{<<"idle">>, person(Name)}]};
handle_call(_Command, _From, _History) ->
    {reply, {error, bad_command}, []}.

person(Name) ->
    #{<<"from">> => Name}.

person(Name, Text) ->
    #{<<"from">> => Name, <<"text">> => Text}.

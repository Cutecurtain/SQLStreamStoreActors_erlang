%%%-------------------------------------------------------------------
%% @doc Same secret as `actors_secret`, without `format_status`. The
%% shell default must hide the domain and the last message.
%% @end
%%%-------------------------------------------------------------------

-module(actors_secret_plain).

-behaviour(sql_stream_store_actors_gen_server).

-export([init/1, handle_event/2, handle_call/3]).

-define(SECRET, <<"sss-hidden-payload-9f3a7c">>).

init(_) ->
    {ok, #{secret => ?SECRET, n => 0}}.

handle_event({<<"held">>, #{<<"secret">> := Secret}}, State) ->
    State#{secret => Secret};
handle_event({_, #{<<"n">> := N}}, State) ->
    State#{n => N};
handle_event({_, _}, State) ->
    State.

handle_call(get, _From, State) ->
    {reply, maps:get(n, State), []};
handle_call(domain, _From, State) ->
    {reply, State, []};
handle_call({hold, Secret}, _From, _State) when is_binary(Secret) ->
    {reply, ok, [{<<"held">>, #{<<"secret">> => Secret}}]};
handle_call({crash, _Secret}, _From, _State) ->
    error(crash_now).

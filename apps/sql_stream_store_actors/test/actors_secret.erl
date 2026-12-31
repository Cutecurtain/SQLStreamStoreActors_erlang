%%%-------------------------------------------------------------------
%% @doc Edge that keeps a secret in domain state. `format_status/1`
%% hides that secret. A crash must not print it.
%% @end
%%%-------------------------------------------------------------------

-module(actors_secret).

-behaviour(sql_stream_store_actors_gen_server).
-behaviour(logger_handler).

-export([
    init/1,
    handle_event/2,
    handle_call/3,
    format_status/1,
    secret/0,
    adding_handler/1,
    removing_handler/1,
    log/2
]).

-define(SECRET, <<"sss-hidden-payload-9f3a7c">>).

secret() ->
    ?SECRET.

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

%% Hide the secret in the OTP status map. Walk nested terms so the
%% last message is covered as well as the domain.
format_status(Status) when is_map(Status) ->
    maps:map(fun(_Key, Value) -> hide(Value) end, Status);
format_status(Status) ->
    Status.

hide(?SECRET) ->
    redacted;
hide(Map) when is_map(Map) ->
    maps:map(
        fun
            (secret, _) ->
                redacted;
            (<<"secret">>, _) ->
                redacted;
            (_Key, Value) ->
                hide(Value)
        end,
        Map
    );
hide(List) when is_list(List) ->
    [hide(Item) || Item <- List];
hide(Tuple) when is_tuple(Tuple) ->
    list_to_tuple([hide(Item) || Item <- tuple_to_list(Tuple)]);
hide(Other) ->
    Other.

adding_handler(Config) ->
    {ok, Config}.

removing_handler(_Config) ->
    ok.

log(Event, #{config := Pid}) when is_pid(Pid) ->
    Pid ! {actors_secret_log, Event},
    ok;
log(_Event, _Config) ->
    ok.

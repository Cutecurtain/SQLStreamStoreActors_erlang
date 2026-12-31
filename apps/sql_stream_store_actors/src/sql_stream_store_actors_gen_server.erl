%%%-------------------------------------------------------------------
%% @doc gen_server shell. The user module is not a gen_server.
%%
%% The runtime is boot, claim, append, notify, poison, and the tree.
%% This process reads handler state, calls the user callback, then
%% appends. It does not own domain state. It does not append directory
%% or lease types. It does not touch the cursor. It does not write
%% type `<<"state">>`. `kind/0` and `fold/2` are not called.
%%
%% `handle_event/2` is required on the user module. The wrapper calls
%% it. This shell does not. A command returns `{Type, Body}` facts,
%% not the next domain. A bare map is not an event.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_gen_server).

-behaviour(gen_server).

%% OTP 27 deprecates `format_status/2`. The shell still exports it
%% for a user module that only implements the legacy callback.
-compile(nowarn_deprecated_callback).

-export([
    start/1,
    init/1,
    handle_continue/2,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3,
    format_status/1,
    format_status/2
]).

%% User module. Missing `init/1` seeds the args. The runtime calls it.
%% It is not written. Missing `handle_call/3` is `{error, bad_command}`.
-callback handle_event({binary(), term()}, term()) -> term().
-callback init(term()) -> {ok, term()} | {error, term()}.
-callback handle_call(term(), term(), term()) ->
    {reply, term(), [{binary(), term()}]} |
    {stop, term(), term(), [{binary(), term()}]}.
-callback handle_cast(term(), term()) -> {noreply, [{binary(), term()}]}.
-callback handle_info(term(), term()) -> {noreply, [{binary(), term()}]}.
-callback terminate(term(), term()) -> term().
%% Facts, or none. An empty list writes nothing. A list is appended,
%% then `handle_event/2` applies it. This does not return the next
%% state. Missing writes nothing. `{error, Reason}` writes nothing.
-callback code_change(term(), term(), term()) ->
    {ok, [{binary(), term()}]} | {error, term()}.
%% Hide secrets in `sys:get_status/1` and in a crash report. The
%% shell calls this. OTP calls the shell. `Status` is the OTP map:
%% `state` is the domain, plus `message`, `reason`, and `log` when
%% those keys are present. Return a map with the same keys.
-callback format_status(map()) -> map().
%% Legacy. Prefer `format_status/1`. `Opt` is `normal` or
%% `terminate`. The second argument is `[PDict, Domain]`.
-callback format_status(normal | terminate, list()) -> term().

-optional_callbacks([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3,
    format_status/1,
    format_status/2
]).

-spec start(map()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    gen_server:start(?MODULE, Opts, []).

init(Opts) ->
    case sql_stream_store_actors_runtime:boot(Opts) of
        {ok, State} ->
            ok = sql_stream_store_actors_runtime:remember_domain(State),
            {ok, State, {continue, release}};
        {stop, Reason} ->
            {stop, Reason}
    end.

%% Sync is a later call. This only releases.
handle_continue(release, State) ->
    State1 = sql_stream_store_actors_runtime:release(State),
    ok = sql_stream_store_actors_runtime:remember_domain(State1),
    {noreply, State1}.

%% After continue. No other work.
handle_call(sync, _From, State) ->
    {reply, ok, State};
handle_call(fold, _From, State) ->
    {reply, sql_stream_store_actors_runtime:handler_state(State), State};
handle_call(version, _From, State) ->
    {reply, sql_stream_store_actors_runtime:version(State), State};
handle_call(directory, _From, State) ->
    {reply, sql_stream_store_actors_runtime:directory(State), State};
handle_call(which_children, _From, State) ->
    {reply, sql_stream_store_actors_runtime:which_children(State), State};
handle_call({open_child, ChildId, Module, Args}, _From, State) ->
    sql_stream_store_actors_runtime:open_child(State, ChildId, Module, Args);
handle_call({close_child, ChildId}, _From, State) ->
    sql_stream_store_actors_runtime:close_child(State, ChildId);
handle_call(close, _From, State) ->
    sql_stream_store_actors_runtime:close(State);
handle_call({command, Command}, From, State) ->
    command(Command, From, State);
handle_call(_Request, _From, State) ->
    {reply, {error, bad_request}, State}.

handle_cast(Msg, State) ->
    callback_async(handle_cast, Msg, State).

%% A handler exit is never delivered to the user.
handle_info({gen_event_EXIT, _, Reason}, State) ->
    sql_stream_store_actors_runtime:on_handler_exit(Reason, State);
%% `code_change` cannot stop. This runs after resume.
handle_info({sql_stream_store_actors, stop, Reason}, State) ->
    {stop, Reason, State};
handle_info(Info, State) ->
    callback_async(handle_info, Info, State).

terminate(Reason, State) ->
    ok = sql_stream_store_actors_runtime:remember_domain(State),
    user_terminate(Reason, State),
    sql_stream_store_actors_runtime:terminate(State).

%% OTP calls this module. Forward to the user module when it exports
%% `format_status`. Otherwise hide the domain and the last message.
-spec format_status(map()) -> map().
format_status(Status) ->
    Formatted = sql_stream_store_actors_runtime:format_status(Status),
    ok = sql_stream_store_actors_runtime:forget_domain_after_status(Status),
    Formatted.

-spec format_status(normal | terminate, list()) -> term().
format_status(Opt, StatusData) ->
    Formatted = sql_stream_store_actors_runtime:format_status(Opt, StatusData),
    ok = sql_stream_store_actors_runtime:forget_domain_after_status(Opt),
    Formatted.

%% Library Extra only refreshes the cached callback. It is not the
%% user's, and it writes nothing. Otherwise the user returns facts.
%% `handle_event/2` applies them. The shell map is not the domain.
code_change(OldVsn, State, Extra) ->
    case sql_stream_store_actors_runtime:library_upgrade(Extra) of
        true ->
            {ok, State};
        false ->
            case sql_stream_store_actors_runtime:finish_code_change(
                sql_stream_store_actors_runtime:code_change(State, OldVsn, Extra)
            ) of
                {ok, State1} = Ok ->
                    ok = sql_stream_store_actors_runtime:remember_domain(State1),
                    Ok;
                Other ->
                    Other
            end
    end.

%% In this process. The callback does not reply and does not return a
%% new domain. `From` may be copied into a fact.
command(Command, From, State) ->
    Module = maps:get(module, State),
    case exported(Module, handle_call, 3) of
        false ->
            {reply, {error, bad_command}, State};
        true ->
            invoke_call(Module, Command, From, State)
    end.

invoke_call(Module, Command, From, State) ->
    Domain = sql_stream_store_actors_runtime:handler_state(State),
    try Module:handle_call(Command, From, Domain) of
        {reply, Reply, Events} ->
            command_events({reply, Reply}, State, Events);
        {stop, Reason, Reply, Events} ->
            command_events({stop, Reason, Reply}, State, Events);
        _ ->
            {reply, {error, bad_command}, State}
    catch
        _:_ ->
            {stop, command_failed, {error, command_failed}, State}
    end.

command_events(Result, State, Events) ->
    case valid_events(Events) of
        true ->
            apply_events(Result, State, Events);
        false ->
            {reply, {error, bad_command}, State}
    end.

%% Append, then the user's reply. An append stop wins. Do not send
%% the user's Reply on `fold_failed`, `reserved_type`, or any error.
apply_events(Result, State, Events) ->
    case sql_stream_store_actors_runtime:append_facts(State, Events) of
        {ok, State1} ->
            applied(Result, State1);
        Other ->
            append_call(Other, State)
    end.

applied({reply, Reply}, State) ->
    ok = sql_stream_store_actors_runtime:remember_domain(State),
    {reply, Reply, State};
applied({stop, Reason, Reply}, State) ->
    ok = sql_stream_store_actors_runtime:remember_domain(State),
    {stop, Reason, Reply, State}.

append_call({error, reserved_type}, State) ->
    {reply, {error, reserved_type}, State};
append_call({error, Reason}, State) ->
    {reply, {error, Reason}, State};
append_call({stop, normal, {error, wrong_expected_version}, _} = Stop, _State) ->
    Stop;
append_call({stop, {fold_failed, _Ref}, _} = Stop, _State) ->
    Stop;
append_call({stop, _Reason, _State1} = Stop, _State) ->
    Stop.

callback_async(Fun, Msg, State) ->
    Module = maps:get(module, State),
    case exported(Module, Fun, 2) of
        false ->
            {noreply, State};
        true ->
            invoke_async(Fun, Module, Msg, State)
    end.

invoke_async(Fun, Module, Msg, State) ->
    Domain = sql_stream_store_actors_runtime:handler_state(State),
    try user_async(Fun, Module, Msg, Domain) of
        {noreply, Events} ->
            async_events(State, Events);
        _ ->
            {noreply, State}
    catch
        _:_ ->
            {stop, command_failed, State}
    end.

user_async(handle_cast, Module, Msg, Domain) ->
    Module:handle_cast(Msg, Domain);
user_async(handle_info, Module, Msg, Domain) ->
    Module:handle_info(Msg, Domain).

async_events(State, Events) ->
    case valid_events(Events) of
        true ->
            apply_async(State, Events);
        false ->
            {noreply, State}
    end.

%% A timeout is not part of the callback return and is not appended.
%% `{error, _}` stays up on the old state. Cast has no reply, so
%% `wrong_expected_version` is `{stop, normal, State}`.
apply_async(State, Events) ->
    case sql_stream_store_actors_runtime:append_facts(State, Events) of
        {ok, State1} ->
            ok = sql_stream_store_actors_runtime:remember_domain(State1),
            {noreply, State1};
        {error, _Reason} ->
            {noreply, State};
        {stop, normal, {error, wrong_expected_version}, State1} ->
            {stop, normal, State1};
        {stop, {fold_failed, Ref}, State1} ->
            {stop, {fold_failed, Ref}, State1};
        {stop, Reason, State1} ->
            {stop, Reason, State1}
    end.

%% `{Type, Body}` with a binary type. A bare map is not wrapped as
%% `<<"state">>`. A bad list writes nothing.
valid_events([]) ->
    true;
valid_events([{Type, _Body} | Rest]) when is_binary(Type) ->
    valid_events(Rest);
valid_events(_) ->
    false.

exported(Module, Fun, Arity) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity).

user_terminate(Reason, #{module := Module} = State) ->
    case exported(Module, terminate, 2) of
        false ->
            ok;
        true ->
            try
                Module:terminate(Reason, sql_stream_store_actors_runtime:handler_state(State))
            catch
                _:_ ->
                    ok
            end
    end;
user_terminate(_Reason, _State) ->
    ok.

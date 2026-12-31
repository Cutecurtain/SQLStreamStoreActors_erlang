%%%-------------------------------------------------------------------
%% @doc gen_statem shell. The user module is not a gen_statem.
%%
%% `handle_event/4` decides. `handle_event/2` evolves. The wrapper
%% calls `/2`. This shell does not. Examples use `state_functions`.
%%
%% The shell does not own domain state. It does not append directory
%% or lease types, and it does not touch the cursor. After notify it
%% reads the name back. That is the gen_statem state name.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_gen_statem).

-behaviour(gen_statem).

%% OTP 27 deprecates `format_status/2`. Keep the legacy callback for
%% a user module that only exports that arity.
-compile(nowarn_deprecated_callback).

-export([
    start/1,
    callback_mode/0,
    init/1,
    handle_event/4,
    terminate/3,
    code_change/4,
    format_status/1,
    format_status/2
]).

-callback callback_mode() -> state_functions | handle_event_function.

%% Evolve. `{Type, Body}` in, `{StateName, Data}` out. The wrapper
%% calls this. The shell does not.
-callback handle_event({binary(), term()}, {term(), term()}) -> {term(), term()}.

-callback init(term()) -> {ok, term(), term()} | {error, term()}.

-callback terminate(term(), term(), term()) -> term().
%% Facts, or none. An empty list writes nothing. A list is appended,
%% then `handle_event/2` applies it. A name that is not the result of
%% that apply cannot be replayed. This does not return the next name.
%% Missing writes nothing. `{error, Reason}` writes nothing.
-callback code_change(term(), term(), term(), term()) ->
    {ok, [{binary(), term()}]} | {error, term()}.

%% Decide, `handle_event_function` only. Optional so a
%% `state_functions` user is not forced to export it. State function
%% names are not callbacks.
-callback handle_event(term(), term(), term(), term()) -> term().

%% Hide secrets in `sys:get_status/1` and in a crash report. `state`
%% is the domain. Prefer `format_status/1`.
-callback format_status(map()) -> map().
-callback format_status(normal | terminate, list()) -> term().

-optional_callbacks([
    init/1,
    terminate/3,
    handle_event/4,
    code_change/4,
    format_status/1,
    format_status/2
]).

%% No name. No link. The dispatcher links after `{ok, Pid}`.
-spec start(map()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    gen_statem:start(?MODULE, Opts, []).

-spec callback_mode() -> handle_event_function.
callback_mode() ->
    handle_event_function.

%% No `handle_continue`. The internal event runs after init returns
%% and before the sync call is answered. A failed release is not an
%% init exit. Do not catch it.
-spec init(map()) ->
    {ok, term(), map(), [{next_event, internal, release}]} | {stop, term()}.
init(Opts) ->
    case sql_stream_store_actors_runtime:boot(Opts) of
        {ok, State} ->
            ok = sql_stream_store_actors_runtime:remember_domain(State),
            Name = state_name(sql_stream_store_actors_runtime:handler_state(State)),
            {ok, Name, State, [{next_event, internal, release}]};
        {stop, Reason} ->
            {stop, Reason}
    end.

-spec handle_event(term(), term(), term(), map()) -> term().
handle_event(internal, release, _Name, State) ->
    State1 = sql_stream_store_actors_runtime:release(State),
    ok = sql_stream_store_actors_runtime:remember_domain(State1),
    {keep_state, State1};
handle_event({call, From}, sync, _Name, State) ->
    reply(From, ok, State);
handle_event({call, From}, fold, _Name, State) ->
    reply(From, sql_stream_store_actors_runtime:handler_state(State), State);
handle_event({call, From}, version, _Name, State) ->
    reply(From, sql_stream_store_actors_runtime:version(State), State);
handle_event({call, From}, directory, _Name, State) ->
    reply(From, sql_stream_store_actors_runtime:directory(State), State);
handle_event({call, From}, which_children, _Name, State) ->
    reply(From, sql_stream_store_actors_runtime:which_children(State), State);
handle_event({call, From}, {open_child, ChildId, Module, Args}, _Name, State) ->
    translate(
        From,
        sql_stream_store_actors_runtime:open_child(State, ChildId, Module, Args)
    );
handle_event({call, From}, {close_child, ChildId}, _Name, State) ->
    translate(From, sql_stream_store_actors_runtime:close_child(State, ChildId));
handle_event({call, From}, close, _Name, State) ->
    translate(From, sql_stream_store_actors_runtime:close(State));
handle_event({call, From}, {command, Command}, Name, State) ->
    %% The user sees `{call, From}` and `Command`, not `{command, Command}`.
    decide({call, From}, Command, Name, State);
handle_event({call, From}, _Request, _Name, State) ->
    reply(From, {error, bad_request}, State);
handle_event(cast, EventContent, Name, State) ->
    decide(cast, EventContent, Name, State);
handle_event(info, {gen_event_EXIT, _, Reason}, _Name, State) ->
    sql_stream_store_actors_runtime:on_handler_exit(Reason, State);
%% `code_change` cannot stop. This runs after resume.
handle_event(info, {sql_stream_store_actors, stop, Reason}, _Name, State) ->
    {stop, Reason, State};
handle_event(info, Message, Name, State) ->
    decide(info, Message, Name, State);
%% A kept timeout action fires here. It is not a fact. Evolve does not arm it.
handle_event(timeout, EventContent, Name, State) ->
    decide(timeout, EventContent, Name, State);
handle_event(state_timeout, EventContent, Name, State) ->
    decide(state_timeout, EventContent, Name, State);
handle_event({timeout, _TimeoutName} = EventType, EventContent, Name, State) ->
    decide(EventType, EventContent, Name, State).

-spec terminate(term(), term(), term()) -> ok.
terminate(Reason, Name, State) ->
    ok = sql_stream_store_actors_runtime:remember_domain(State),
    try user_terminate(Reason, Name, State)
    catch
        _:_ ->
            ok
    end,
    sql_stream_store_actors_runtime:terminate(State).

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

%% Library Extra only refreshes the cached callback fun. OTP does that
%% after this returns, not on resume. It writes nothing. Otherwise the
%% user returns facts. `handle_event/2` applies them. The name read
%% back is the gen_statem state name.
-spec code_change(term(), term(), map(), term()) ->
    {ok, term(), map()} | {error, term()}.
code_change(OldVsn, Name, State, Extra) ->
    case sql_stream_store_actors_runtime:library_upgrade(Extra) of
        true ->
            {ok, Name, State};
        false ->
            case sql_stream_store_actors_runtime:finish_code_change(
                sql_stream_store_actors_runtime:code_change(State, OldVsn, Extra)
            ) of
                {ok, State1} ->
                    ok = sql_stream_store_actors_runtime:remember_domain(State1),
                    Name1 = state_name(sql_stream_store_actors_runtime:handler_state(State1)),
                    {ok, Name1, State1};
                {error, Reason} ->
                    {error, Reason}
            end
    end.

reply(From, Reply, State) ->
    {keep_state, State, [{reply, From, Reply}]}.

%% `{stop, Reason, Data, Actions}` is not a gen_statem return. Reply,
%% then stop, with the same reason and data.
stop_reply(Reason, From, Reply, State) ->
    {stop_and_reply, Reason, [{reply, From, Reply}], State}.

translate(From, {reply, Reply, State1}) ->
    reply(From, Reply, State1);
translate(From, {stop, normal, Reply, State1}) ->
    stop_reply(normal, From, Reply, State1).

%% Shell-owned calls are matched above and are not delivered.
%% `{StateName, Data}` is the handler seed. Otherwise the data is the
%% whole term and the name is the current gen_statem state name.
decide(EventType, EventContent, Name, State) ->
    Module = maps:get(module, State),
    {CallName, Domain} = parts(Name, sql_stream_store_actors_runtime:handler_state(State)),
    case user_fun(Module, CallName) of
        error ->
            bad_command(EventType, State);
        Mode ->
            invoke(Mode, Module, CallName, EventType, EventContent, Domain, Name, State)
    end.

parts(_Name, {CallName, Domain}) ->
    {CallName, Domain};
parts(Name, HandlerState) ->
    {Name, HandlerState}.

user_fun(Module, Name) ->
    case mode(Module) of
        state_functions when is_atom(Name) ->
            case exported(Module, Name, 3) of
                true ->
                    state_functions;
                false ->
                    error
            end;
        handle_event_function ->
            case exported(Module, handle_event, 4) of
                true ->
                    handle_event_function;
                false ->
                    error
            end;
        _Other ->
            error
    end.

mode(Module) ->
    case exported(Module, callback_mode, 0) of
        true ->
            try Module:callback_mode() of
                state_functions ->
                    state_functions;
                handle_event_function ->
                    handle_event_function;
                _Other ->
                    error
            catch
                _:_ ->
                    error
            end;
        false ->
            error
    end.

invoke(Mode, Module, CallName, EventType, EventContent, Domain, Name, State) ->
    try user_call(Mode, Module, CallName, EventType, EventContent, Domain) of
        Result ->
            case accepted(EventType, Result) of
                {ok, Reply, Events, Actions} ->
                    apply_events(EventType, Reply, Name, State, Events, Actions);
                error ->
                    bad_command(EventType, State)
            end
    catch
        _:_ ->
            command_failed(EventType, State)
    end.

%% Decide. Do not call `handle_event/2`.
user_call(state_functions, Module, Name, EventType, EventContent, Domain) ->
    Module:Name(EventType, EventContent, Domain);
user_call(handle_event_function, Module, Name, EventType, EventContent, Domain) ->
    Module:handle_event(EventType, EventContent, Name, Domain).

%% A call is `{keep_state, Reply, Events}` or with actions.
%% A cast, info, or timeout is `{keep_state, Events}` or with actions.
%% `{next_state, _, _}` is not a decide return. A name that is not the
%% result of `handle_event/2` cannot be replayed.
accepted({call, _From}, {keep_state, Reply, Events, Actions}) ->
    both(Reply, Events, Actions);
accepted({call, _From}, {keep_state, Reply, Events}) ->
    events_only(Reply, Events);
accepted({call, _From}, _Result) ->
    error;
accepted(_EventType, {keep_state, Events, Actions}) ->
    both(ok, Events, Actions);
accepted(_EventType, {keep_state, Events}) ->
    events_only(ok, Events);
accepted(_EventType, _Result) ->
    error.

both(Reply, Events, Actions) ->
    case {events(Events), actions(Actions)} of
        {{ok, Events1}, {ok, Actions1}} ->
            {ok, Reply, Events1, Actions1};
        _Other ->
            error
    end.

events_only(Reply, Events) ->
    case events(Events) of
        {ok, Events1} ->
            {ok, Reply, Events1, []};
        error ->
            error
    end.

%% `{Type, Body}`, Type a binary. Not a bare map. Not wrapped as
%% `<<"state">>` by this shell.
events(Events) ->
    case valid_events(Events) of
        true ->
            {ok, Events};
        false ->
            error
    end.

valid_events([]) ->
    true;
valid_events([{Type, _Body} | Rest]) when is_binary(Type) ->
    valid_events(Rest);
valid_events(_) ->
    false.

%% Process-local. Not appended. A restart does not reconstruct them.
actions(Actions) ->
    actions(Actions, []).

actions([], Acc) ->
    {ok, lists:reverse(Acc)};
actions([Action | Rest], Acc) ->
    case keep_action(Action) of
        true ->
            actions(Rest, [Action | Acc]);
        false ->
            actions(Rest, Acc)
    end;
actions(_Improper, _Acc) ->
    error.

keep_action(postpone) ->
    true;
keep_action({postpone, _}) ->
    true;
keep_action(Action) when is_tuple(Action), tuple_size(Action) >= 1 ->
    element(1, Action) =:= timeout orelse element(1, Action) =:= state_timeout;
keep_action(_) ->
    false.

apply_events(EventType, Reply, Name, State, Events, Actions) ->
    case sql_stream_store_actors_runtime:append_facts(State, Events) of
        {ok, State1} ->
            ok = sql_stream_store_actors_runtime:remember_domain(State1),
            committed(EventType, Reply, Name, State1, Actions);
        {error, Reason} ->
            append_error(EventType, Reason, State);
        {stop, normal, {error, wrong_expected_version}, State1} ->
            lost_version(EventType, State1);
        {stop, {fold_failed, Ref}, State1} ->
            %% No reply. Do not write poison. The next boot does.
            {stop, {fold_failed, Ref}, State1};
        {stop, Reason, State1} ->
            {stop, Reason, State1}
    end.

committed(EventType, Reply, Name, State1, Actions) ->
    Name1 = state_name(sql_stream_store_actors_runtime:handler_state(State1)),
    ResultActions = reply_actions(EventType, Reply) ++ Actions,
    case Name1 =:= Name of
        true ->
            {keep_state, State1, ResultActions};
        false ->
            {next_state, Name1, State1, ResultActions}
    end.

reply_actions({call, From}, Reply) ->
    [{reply, From, Reply}];
reply_actions(_EventType, _Reply) ->
    [].

append_error({call, From}, Reason, State) ->
    reply(From, {error, Reason}, State);
append_error(_EventType, _Reason, State) ->
    {keep_state, State}.

lost_version({call, From}, State1) ->
    stop_reply(normal, From, {error, wrong_expected_version}, State1);
lost_version(_EventType, State1) ->
    {stop, normal, State1}.

bad_command({call, From}, State) ->
    reply(From, {error, bad_command}, State);
bad_command(_EventType, State) ->
    %% Cast, info, or timeout. Ignore. Write nothing.
    {keep_state, State}.

command_failed({call, From}, State) ->
    stop_reply(command_failed, From, {error, command_failed}, State);
command_failed(_EventType, State) ->
    {stop, command_failed, State}.

state_name({Name, _Data}) ->
    Name;
state_name(_) ->
    undefined.

domain({_Name, Domain}) ->
    Domain;
domain(HandlerState) ->
    HandlerState.

user_terminate(Reason, Name, State) ->
    Module = maps:get(module, State),
    case exported(Module, terminate, 3) of
        true ->
            Handler = sql_stream_store_actors_runtime:handler_state(State),
            Module:terminate(Reason, Name, domain(Handler));
        false ->
            ok
    end.

exported(Module, Fun, Arity) when is_atom(Module), is_atom(Fun) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity);
exported(_, _, _) ->
    false.

%%%-------------------------------------------------------------------
%% @doc Supervisor shell. The user module is not a gen_server.
%%
%% The registered process is the supervisor. This shell stays beside
%% it only when the user module exports `handle_call/3`. Claim and
%% the directory fold for that shell stay here. A supervisor with no
%% `handle_call/3` has no shell. Its `init` claims and folds. A later
%% `child_opened` is appended by the child start function. Quarantine
%% is unchanged.
%%
%% The user callback is the normal supervisor callback. `init/1`
%% returns `{ok, {Flags, ChildSpecs}}`. Flags are strategy, intensity,
%% and period. The child list is what to open. Those opens are
%% `child_opened` facts. The directory fold applies them. A shell's
%% domain seed is the start args, not this return. `handle_event/2`
%% applies user facts. The user does not reimplement the directory.
%%
%% The runtime is boot, claim, append, notify, poison, and the tree.
%% This process reads handler state, calls the user callback, then
%% appends. It does not own domain state. It does not own the
%% directory. `directory/1` reads the directory handler. It does not
%% append directory or lease types. It does not touch the cursor. It
%% does not write type `<<"state">>`. `kind/0` and `fold/2` are not
%% called.
%%
%% `handle_event/2` on the user module is optional. Missing means user
%% events do not change domain state. The wrapper skips a missing
%% `handle_event/2`. This shell does not implement it. A present
%% function that raises is `fold_failed`. That is the wrapper.
%%
%% `open_child/4` and `close_child/2` are runtime calls, not callbacks.
%% A command returns `{Type, Body}` facts, not the next domain. A bare
%% map is not an event.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_supervisor).

-behaviour(gen_server).

%% OTP 27 deprecates `format_status/2`. Keep the legacy callback for
%% a user module that only exports that arity.
-compile(nowarn_deprecated_callback).

-export([
    start/1,
    init_config/2,
    default_flags/0,
    install_directory/1,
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

%% User module. `init/1` is the supervisor callback. Same shape as
%% `supervisor:init/1`. It is not written. Missing `init/1` is
%% `one_for_one`, intensity 1, period 5, and no static children.
%% `handle_call/3` is optional. Missing is `{error, bad_command}`.
%% A present `handle_call/3` keeps the shell. Its domain seed is the
%% start args.
-callback init(term()) ->
    {ok, {sup_flags(), [child_spec()]}} | ignore.
-type sup_flags() ::
    #{
        strategy => one_for_one | one_for_all | rest_for_one,
        intensity => non_neg_integer(),
        period => pos_integer(),
        auto_shutdown => never | any_significant | all_significant
    }
    | {one_for_one | one_for_all | rest_for_one, non_neg_integer(), pos_integer()}.
-type child_spec() ::
    {binary(), {module(), term()}}
    | {binary(), {module(), term()}, permanent | transient | temporary}
    | {binary(), {module(), atom(), term()}, permanent | transient | temporary, term(), worker | supervisor, term()}
    | #{id := binary(), start := {module(), term()} | {module(), atom(), term()}}.
-callback handle_event({binary(), term()}, term()) -> term().
-callback handle_call(term(), term(), term()) ->
    {reply, term(), [{binary(), term()}]} |
    {stop, term(), term(), [{binary(), term()}]}.
-callback handle_cast(term(), term()) -> {noreply, [{binary(), term()}]}.
-callback handle_info(term(), term()) -> {noreply, [{binary(), term()}]}.
-callback terminate(term(), term()) -> term().
%% Hide secrets in `sys:get_status/1` and in a crash report.
-callback format_status(map()) -> map().
-callback format_status(normal | terminate, list()) -> term().
%% Not a user callback. The directory is the library's facts. A code
%% change refreshes this process and writes nothing. A fact belongs
%% on a child.

-optional_callbacks([
    init/1,
    handle_event/2,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    format_status/1,
    format_status/2
]).

%% A supervisor with `handle_call/3` keeps this shell. One without
%% does not. The registered pid is the supervisor either way.
%% `init/1` runs in that process, not here. Calling it in the caller
%% would make `self()` the wrong pid.
-spec start(map()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    case sql_stream_store_actors_runtime:has_call(maps:get(module, Opts, undefined)) of
        true ->
            start_with_shell(Opts);
        false ->
            sql_stream_store_actors_tree:start_pure(Opts)
    end.

start_with_shell(Opts) ->
    case sql_stream_store_actors_tree:start_front(Opts) of
        {ok, Sup, Inner, Config} ->
            start_shell(maps:merge(Opts, Config#{supervisor => Sup, tree => Inner}), Sup);
        ignore ->
            ignore;
        {error, Reason} ->
            {error, Reason}
    end.

start_shell(Opts, Sup) ->
    case gen_server:start(?MODULE, Opts, []) of
        {ok, Shell} ->
            case sql_stream_store_actors_tree:attach_shell(Sup, Shell) of
                ok ->
                    {ok, Sup};
                {error, Reason} ->
                    exit(Shell, kill),
                    stop_front(Sup),
                    {error, Reason}
            end;
        ignore ->
            stop_front(Sup),
            ignore;
        {error, _} = Error ->
            stop_front(Sup),
            Error
    end.

stop_front(Sup) ->
    try gen_server:stop(Sup, shutdown, infinity) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

%% OTP defaults. A map may omit a key. `simple_one_for_one` is not a
%% strategy here: every child has a stream id, and that strategy does
%% not name one.
-spec default_flags() -> map().
default_flags() ->
    #{strategy => one_for_one, intensity => 1, period => 5}.

%% Called from the supervisor process, once. Not from the caller.
-spec init_config(module(), term()) ->
    {ok, map(), [map()]} | ignore | {error, term()}.
init_config(Module, Args) when is_atom(Module) ->
    case code:ensure_loaded(Module) of
        {module, Module} ->
            read_init(Module, Args);
        {error, _} ->
            {error, {start_failed, #{kind => <<"start_failed">>}}}
    end;
init_config(_, _) ->
    {error, {start_failed, #{kind => <<"start_failed">>}}}.

read_init(Module, Args) ->
    case erlang:function_exported(Module, init, 1) of
        false ->
            {ok, default_flags(), []};
        true ->
            try Module:init(Args) of
                ignore ->
                    ignore;
                {ok, {Flags, Children}} ->
                    config(Flags, Children);
                {error, _} ->
                    {error, init_failed};
                _ ->
                    {error, init_failed}
            catch
                _:_ ->
                    {error, init_failed}
            end
    end.

config(Flags, Children) ->
    case normalize_flags(Flags) of
        {ok, Flags1} ->
            case normalize_children(Children) of
                {ok, Specs} ->
                    {ok, Flags1, Specs};
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

normalize_flags({Strategy, Intensity, Period}) ->
    normalize_flags(#{strategy => Strategy, intensity => Intensity, period => Period});
normalize_flags({Strategy, Intensity, Period, Auto}) ->
    normalize_flags(#{
        strategy => Strategy,
        intensity => Intensity,
        period => Period,
        auto_shutdown => Auto
    });
normalize_flags(Flags) when is_map(Flags) ->
    Strategy = maps:get(strategy, Flags, one_for_one),
    Intensity = maps:get(intensity, Flags, 1),
    Period = maps:get(period, Flags, 5),
    Auto = maps:get(auto_shutdown, Flags, undefined),
    case flag_error(Flags, Strategy, Intensity, Period, Auto) of
        ok ->
            {ok, flag_map(Strategy, Intensity, Period, Auto)};
        Reason ->
            {error, {bad_flags, Reason}}
    end;
normalize_flags(Other) ->
    {error, {bad_flags, Other}}.

flag_error(Flags, Strategy, Intensity, Period, Auto) ->
    case unknown_flag(maps:keys(Flags)) of
        ok ->
            flag_values(Strategy, Intensity, Period, Auto);
        Reason ->
            Reason
    end.

unknown_flag([]) ->
    ok;
unknown_flag([strategy | Rest]) ->
    unknown_flag(Rest);
unknown_flag([intensity | Rest]) ->
    unknown_flag(Rest);
unknown_flag([period | Rest]) ->
    unknown_flag(Rest);
unknown_flag([auto_shutdown | Rest]) ->
    unknown_flag(Rest);
unknown_flag([Key | _]) ->
    Key.

flag_values(simple_one_for_one, _, _, _) ->
    simple_one_for_one;
flag_values(Strategy, _, _, _) when
    Strategy =/= one_for_one, Strategy =/= one_for_all, Strategy =/= rest_for_one
->
    strategy;
flag_values(_, Intensity, _, _) when not is_integer(Intensity); Intensity < 0 ->
    intensity;
flag_values(_, _, Period, _) when not is_integer(Period); Period < 1 ->
    period;
flag_values(_, _, _, undefined) ->
    ok;
flag_values(_, _, _, never) ->
    ok;
flag_values(_, _, _, any_significant) ->
    ok;
flag_values(_, _, _, all_significant) ->
    ok;
flag_values(_, _, _, _) ->
    auto_shutdown.

flag_map(Strategy, Intensity, Period, undefined) ->
    #{strategy => Strategy, intensity => Intensity, period => Period};
flag_map(Strategy, Intensity, Period, Auto) ->
    #{strategy => Strategy, intensity => Intensity, period => Period, auto_shutdown => Auto}.

normalize_children(Children) when is_list(Children) ->
    normalize_children(Children, [], #{});
normalize_children(_) ->
    {error, {bad_child_spec, children}}.

normalize_children([], Acc, _Seen) ->
    {ok, lists:reverse(Acc)};
normalize_children([Spec | Rest], Acc, Seen) ->
    case child_spec(Spec) of
        {ok, #{id := Id} = Normalized} ->
            case maps:is_key(Id, Seen) of
                true ->
                    {error, {bad_child_spec, duplicate_id}};
                false ->
                    normalize_children(Rest, [Normalized | Acc], Seen#{Id => true})
            end;
        {error, bad_id} ->
            {error, bad_id};
        error ->
            {error, {bad_child_spec, Spec}}
    end.

child_spec({Id, Start}) ->
    child_spec(Id, Start, transient);
child_spec({Id, Start, Restart}) ->
    child_spec(Id, Start, Restart);
%% Old OTP tuple. Shutdown, type, and modules are the library's.
child_spec({Id, Start, Restart, _Shutdown, _Type, _Modules}) ->
    child_spec(Id, Start, Restart);
child_spec(#{id := Id, start := Start} = Spec) ->
    child_spec(Id, Start, maps:get(restart, Spec, transient));
child_spec(_) ->
    error.

child_spec(Id, Start, Restart) ->
    case sql_stream_store_actors_id:validate(Id) of
        ok ->
            case {start_mfa(Start), restart_type(Restart)} of
                {{ok, Module, Args}, {ok, Restart}} ->
                    {ok, #{id => Id, module => Module, args => Args, restart => Restart}};
                _ ->
                    error
            end;
        {error, bad_id} ->
            {error, bad_id}
    end.

%% `{Module, Args}` is the actor form. `{Module, Function, Args}` is
%% the OTP MFA. The function is not called. The library starts the
%% child. `Args` is the term `init/1` receives.
start_mfa({Module, Args}) when is_atom(Module) ->
    {ok, Module, Args};
start_mfa({Module, Function, Args}) when is_atom(Module), is_atom(Function) ->
    {ok, Module, Args};
start_mfa(_) ->
    error.

restart_type(permanent) ->
    {ok, permanent};
restart_type(transient) ->
    {ok, transient};
restart_type(temporary) ->
    {ok, temporary};
restart_type(_) ->
    error.

%% Adds the directory handler. Seed `#{}. The runtime calls this after
%% the manager starts. A second call does not add another handler.
%% An edge does not call it.
-spec install_directory(pid()) -> ok | {error, term()}.
install_directory(Manager) when is_pid(Manager) ->
    Id = sql_stream_store_actors_directory:handler_id(),
    case lists:member(Id, gen_event:which_handlers(Manager)) of
        true ->
            ok;
        false ->
            add_directory(Manager, Id)
    end.

add_directory(Manager, Id) ->
    case gen_event:add_sup_handler(Manager, Id, #{}) of
        ok ->
            ok;
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, Other}
    end.

init(Opts) ->
    monitor_supervisor(maps:get(supervisor, Opts, undefined)),
    case sql_stream_store_actors_runtime:boot(Opts) of
        {ok, State} ->
            ok = sql_stream_store_actors_runtime:remember_domain(State),
            {ok, State, {continue, release}};
        {stop, Reason} ->
            {stop, Reason}
    end.

monitor_supervisor(Sup) when is_pid(Sup) ->
    monitor(process, Sup),
    ok;
monitor_supervisor(_) ->
    ok.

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

%% A handler exit is never delivered to the user. The supervisor
%% dying is not a user message either.
handle_info({'DOWN', _, process, Sup, Reason}, #{supervisor := Sup} = State) when is_pid(Sup) ->
    {stop, Reason, State};
handle_info({gen_event_EXIT, _, Reason}, State) ->
    sql_stream_store_actors_runtime:on_handler_exit(Reason, State);
handle_info(Info, State) ->
    callback_async(handle_info, Info, State).

terminate(Reason, State) ->
    ok = sql_stream_store_actors_runtime:remember_domain(State),
    user_terminate(Reason, State),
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

%% Not a user callback. Refreshes this process. Writes nothing.
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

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

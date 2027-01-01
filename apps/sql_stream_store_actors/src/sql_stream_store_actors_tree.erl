%%%-------------------------------------------------------------------
%% @doc Registered supervisor, with the one_for_one tree beside the shell.
%%
%% The process registered for the stream id is this module. It answers
%% `supervisor:which_children/1`, `supervisor:count_children/1`, and
%% `supervisor:start_child/2`. The only accepted child spec is an actor
%% spec, `{Id, {Module, Args}}`. Anything else is
%% `{error, bad_child_spec}` and does not call the shell, so it writes
%% nothing.
%%
%% A shell, when the user module exports `handle_call/3`, is linked
%% beside this process. It is not a child. A supervisor with no
%% `handle_call/3` has no shell. That `init` claims and folds the
%% directory. Children run under the inner supervisor. Its flags come
%% from the user `init/1`. A later start appends `child_opened` in
%% the child start function. It does not call this process back.
%% `one_for_all` and `rest_for_one` only restart children already in
%% that tree. Those are children the directory opened. The restart
%% start function does not append another `child_opened`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_tree).

-behaviour(supervisor).

%% OTP 27 deprecates `format_status/2`. Keep the legacy callback for
%% a caller that still uses that arity.
-compile(nowarn_deprecated_callback).

-export([
    start_link/0,
    start_front/1,
    start_pure/1,
    attach_shell/2,
    is_supervisor/1,
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3,
    format_status/1,
    format_status/2
]).

-define(PIDS, sql_stream_store_actors_supervisor_pids).

%% Fallback tree. A supervisor passes its own flags.
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    supervisor:start_link(?MODULE, {flags, sql_stream_store_actors_supervisor:default_flags()}).

%% Registered process. Not linked to the caller. `start_supervised`
%% links after the shell is up. User `init/1` runs in this process.
-spec start_front(map()) -> {ok, pid(), pid(), map()} | ignore | {error, term()}.
start_front(Opts) when is_map(Opts) ->
    case gen_server:start(?MODULE, {front, Opts}, []) of
        {ok, Sup} ->
            case gen_server:call(Sup, take_config, infinity) of
                {ok, Inner, Config} when is_pid(Inner) ->
                    {ok, Sup, Inner, Config};
                Other ->
                    _ = stop_quiet(Sup),
                    {error, Other}
            end;
        ignore ->
            ignore;
        {error, Reason} ->
            {error, Reason}
    end.

%% No shell. Claim and the directory fold run in `init`.
-spec start_pure(map()) -> {ok, pid()} | {error, term()}.
start_pure(Opts) when is_map(Opts) ->
    case gen_server:start(?MODULE, {pure, Opts}, []) of
        {ok, Sup} ->
            {ok, Sup};
        ignore ->
            ignore;
        {error, Reason} ->
            {error, Reason}
    end.

%% Shell is beside this process, not a child. Link so a kill of the
%% registered pid collects the shell.
-spec attach_shell(pid(), pid()) -> ok.
attach_shell(Sup, Shell) when is_pid(Sup), is_pid(Shell) ->
    gen_server:call(Sup, {attach_shell, Shell}, infinity).

-spec is_supervisor(pid()) -> boolean().
is_supervisor(Pid) when is_pid(Pid) ->
    case ets:whereis(?PIDS) of
        undefined ->
            false;
        _ ->
            ets:member(?PIDS, Pid)
    end;
is_supervisor(_) ->
    false.

%% Flags from the user `init/1`. No children yet. The shell, or the
%% pure boot, starts them after the claim. Do not fold here.
init({flags, Flags}) when is_map(Flags) ->
    {ok, {Flags, []}};
init({front, Opts}) ->
    %% A supervisor traps exits. This process is linked to the inner
    %% tree and the shell. Without this, killing the tree kills the
    %% registered pid, and that kills the caller.
    process_flag(trap_exit, true),
    front_init(Opts);
init({pure, Opts}) ->
    process_flag(trap_exit, true),
    pure_init(Opts).

handle_call(take_config, _From, #{inner := Inner, sup_flags := Flags, static_children := Children} = State) ->
    {reply, {ok, Inner, #{sup_flags => Flags, static_children => Children}}, State};
handle_call(inner, _From, #{inner := Inner} = State) ->
    {reply, {ok, Inner}, State};
handle_call({attach_shell, Shell}, _From, State) when is_pid(Shell) ->
    link(Shell),
    monitor(process, Shell),
    {reply, ok, State#{shell => Shell}};
handle_call(which_children, _From, #{inner := Inner} = State) ->
    {reply, supervisor:which_children(Inner), State};
handle_call(count_children, _From, #{inner := Inner} = State) ->
    {reply, supervisor:count_children(Inner), State};
handle_call({which_child, Id}, _From, #{inner := Inner} = State) ->
    {reply, supervisor:which_child(Inner, Id), State};
handle_call({get_childspec, Id}, _From, #{inner := Inner} = State) ->
    {reply, supervisor:get_childspec(Inner, Id), State};
handle_call({terminate_child, Id}, _From, #{inner := Inner} = State) ->
    {reply, supervisor:terminate_child(Inner, Id), State};
handle_call({delete_child, Id}, _From, #{inner := Inner} = State) ->
    {reply, supervisor:delete_child(Inner, Id), State};
handle_call({restart_child, Id}, _From, #{inner := Inner} = State) ->
    {reply, supervisor:restart_child(Inner, Id), State};
%% Actor spec only. The shell appends and starts on the inner tree.
%% It does not call this process back. A bad spec does not call the
%% shell, so it writes nothing.
handle_call(sync, _From, #{pure := true} = State) ->
    {reply, ok, State};
handle_call(directory, _From, #{pure := true} = State) ->
    {reply, sql_stream_store_actors_runtime:directory(State), State};
handle_call(version, _From, #{pure := true} = State) ->
    {reply, sql_stream_store_actors_runtime:version(State), State};
handle_call(fold, _From, #{pure := true} = State) ->
    {reply, maps:get(seed, State, #{}), State};
handle_call({close_child, ChildId}, _From, #{pure := true} = State) ->
    pure_reply(sql_stream_store_actors_runtime:close_child(State, ChildId));
handle_call(close, _From, #{pure := true} = State) ->
    pure_reply(sql_stream_store_actors_runtime:close(State));
handle_call({command, _Command}, _From, #{pure := true} = State) ->
    {reply, {error, bad_command}, State};
handle_call({open_child, Id, Module, Args}, From, #{pure := true} = State) ->
    case handle_call({start_child, {Id, {Module, Args}}}, From, State) of
        {reply, {ok, _Pid}, State1} ->
            {reply, ok, State1};
        Other ->
            Other
    end;
handle_call({start_child, {Id, {Module, Args}}}, _From, #{pure := true, inner := Inner} = State)
    when is_binary(Id), is_atom(Module) ->
    pure_start(State, Inner, Id, Module, Args);
handle_call({start_child, {Id, {Module, Args}}}, _From, #{shell := Shell, inner := Inner} = State)
    when is_binary(Id), is_atom(Module), is_pid(Shell) ->
    {reply, open_actor(Shell, Inner, Id, Module, Args), State};
handle_call({start_child, _Spec}, _From, State) ->
    {reply, {error, bad_child_spec}, State};
handle_call(Request, _From, #{shell := Shell} = State) when is_pid(Shell) ->
    {reply, gen_server:call(Shell, Request, infinity), State};
handle_call(_Request, _From, State) ->
    {reply, {error, bad_request}, State}.

handle_cast(Msg, #{shell := Shell} = State) when is_pid(Shell) ->
    gen_server:cast(Shell, Msg),
    {noreply, State};
handle_cast(_Msg, State) ->
    {noreply, State}.

%% The shell's exit is the actor's exit. A normal shell stop must not
%% become `killed` from the inner tree dying first.
handle_info({'EXIT', Pid, Reason}, #{shell := Pid} = State) ->
    {stop, exit_reason(Reason), State};
handle_info({'DOWN', _, process, Pid, Reason}, #{shell := Pid} = State) ->
    {stop, exit_reason(Reason), State};
%% `lost/1` kills the tree while the shell is still answering. That
%% exit must not become this process's reason, or the caller dies
%% before the reply. Intensity is a shutdown, not `killed`.
handle_info({'EXIT', Pid, killed}, #{inner := Pid, shell := Shell} = State) when is_pid(Shell) ->
    {noreply, State#{inner => undefined}};
handle_info({'EXIT', Pid, Reason}, #{inner := Pid} = State) ->
    {stop, exit_reason(Reason), State};
%% Parent `terminate_child` is `exit(Pid, shutdown)`. This process
%% traps exits, so that is a message. Stop. A kill is not this path.
handle_info({'EXIT', _Pid, shutdown}, State) ->
    {stop, shutdown, State};
handle_info({'EXIT', _Pid, {shutdown, _} = Reason}, State) ->
    {stop, Reason, State};
handle_info({'EXIT', _, _}, State) ->
    {noreply, State};
handle_info(Info, #{shell := Shell} = State) when is_pid(Shell) ->
    Shell ! Info,
    {noreply, State};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #{inner := Inner, shell := Shell}) ->
    unregister_held(),
    %% The shell's terminate may not run on kill.
    unregister_front(self()),
    unregister_front(Shell),
    stop_inner(Inner),
    stop_shell(Shell),
    _ = ets:delete(?PIDS, self()),
    ok;
terminate(_Reason, _State) ->
    ok.

%% Inner supervisor state is not a map. A front with a shell must
%% change that shell through sys. `gen_server:call` does not refresh
%% the cached callback fun.
code_change(_OldVsn, State, _Extra) when not is_map(State) ->
    {ok, State};
code_change(OldVsn, #{shell := Shell} = State, Extra) when is_pid(Shell) ->
    case forward_code_change(Shell, OldVsn, Extra) of
        ok ->
            {ok, State};
        {error, Reason} ->
            {error, Reason}
    end;
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% A supervisor with no shell keeps the runtime map in this process.
%% OTP calls this module. Hide the domain, the cursor, and the last
%% message the same way the shells do.
-spec format_status(map()) -> map().
format_status(Status) ->
    sql_stream_store_actors_runtime:format_status(Status).

-spec format_status(normal | terminate, list()) -> term().
format_status(Opt, StatusData) ->
    sql_stream_store_actors_runtime:format_status(Opt, StatusData).

%% If the release handler already suspended the shell, do not resume it.
%% Resuming early makes the handler's later change_code fail.
forward_code_change(Shell, OldVsn, Extra) ->
    try
        case shell_suspended(Shell) of
            true ->
                change_shell(Shell, OldVsn, Extra);
            false ->
                sys:suspend(Shell, infinity),
                try change_shell(Shell, OldVsn, Extra)
                after
                    resume_shell(Shell)
                end
        end
    catch
        _:Reason ->
            {error, Reason}
    end.

shell_suspended(Shell) ->
    case sys:get_status(Shell, infinity) of
        {status, _, {module, _}, [_, suspended | _]} ->
            true;
        {status, _, {module, _}, [_, running | _]} ->
            false
    end.

change_shell(Shell, OldVsn, Extra) ->
    case sys:change_code(
        Shell, sql_stream_store_actors_supervisor, OldVsn, Extra, infinity
    ) of
        ok ->
            ok;
        {error, Reason} ->
            {error, Reason}
    end.

resume_shell(Shell) ->
    try sys:resume(Shell, infinity) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

%% Overwrites a pure-boot registration of this pid as a supervisor shell.
register_front() ->
    try sql_stream_store_actors_upgrade:register(self(), [
        sql_stream_store_actors_tree,
        sql_stream_store_actors_supervisor,
        sql_stream_store_actors
    ]) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

unregister_front(Pid) when is_pid(Pid) ->
    try sql_stream_store_actors_upgrade:unregister(Pid) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end;
unregister_front(_) ->
    ok.

front_init(Opts) ->
    case user_config(Opts) of
        {ok, Flags, Children} ->
            ensure_pids(),
            case start_inner(Flags) of
                {ok, Inner} ->
                    ets:insert(?PIDS, {self(), true}),
                    register_front(),
                    {ok, #{
                        inner => Inner,
                        shell => undefined,
                        sup_flags => Flags,
                        static_children => Children
                    }};
                {error, Reason} ->
                    {stop, Reason}
            end;
        ignore ->
            ignore;
        {error, Reason} ->
            {stop, Reason}
    end.

pure_init(Opts) ->
    case user_config(Opts) of
        {ok, Flags, Children} ->
            ensure_pids(),
            case start_inner(Flags) of
                {ok, Inner} ->
                    ets:insert(?PIDS, {self(), true}),
                    pure_boot(
                        Opts#{
                            tree => Inner,
                            supervisor => self(),
                            pure => true,
                            sup_flags => Flags,
                            static_children => Children
                        },
                        Inner
                    );
                {error, Reason} ->
                    {stop, Reason}
            end;
        ignore ->
            ignore;
        {error, Reason} ->
            {stop, Reason}
    end.

user_config(Opts) ->
    sql_stream_store_actors_supervisor:init_config(
        maps:get(module, Opts, undefined),
        maps:get(args, Opts, #{})
    ).

start_inner(Flags) ->
    supervisor:start_link(?MODULE, {flags, Flags}).

%% Shell already applied `{error, already_open}` and quarantine.
%% `{ok, Pid}` is what `supervisor:start_child/2` returns.
%% Claim and the directory fold are in this init. A failed release
%% does not exit init.
pure_boot(Opts, Inner) ->
    case sql_stream_store_actors_runtime:boot(Opts) of
        {ok, State} ->
            State1 = release_quiet(State),
            %% Boot registered this pid as a supervisor shell.
            register_front(),
            {ok, State1#{inner => Inner, shell => undefined, pure => true}};
        {stop, Reason} ->
            ets:delete(?PIDS, self()),
            exit(Inner, kill),
            {stop, Reason}
    end.

release_quiet(State) ->
    try sql_stream_store_actors_runtime:release(State) of
        State1 when is_map(State1) ->
            State1;
        _ ->
            State
    catch
        _:_ ->
            State
    end.

pure_start(State, Inner, Id, Module, Args) ->
    case sql_stream_store_actors_runtime:open_child(State, Id, Module, Args) of
        {reply, ok, State1} ->
            {reply, {ok, child_pid(Inner, Id)}, State1};
        {reply, {error, Reason}, State1} ->
            {reply, {error, Reason}, State1};
        {stop, Reason, Reply, State1} ->
            {stop, Reason, Reply, State1};
        {stop, Reason, State1} ->
            {stop, Reason, {error, Reason}, State1}
    end.

pure_reply({reply, Reply, State}) ->
    {reply, Reply, State};
pure_reply({stop, Reason, Reply, State}) ->
    {stop, Reason, Reply, State};
pure_reply({stop, Reason, State}) ->
    {stop, Reason, State}.

open_actor(Shell, Inner, Id, Module, Args) ->
    case gen_server:call(Shell, {open_child, Id, Module, Args}, infinity) of
        ok ->
            {ok, child_pid(Inner, Id)};
        {error, Reason} ->
            {error, Reason}
    end.

child_pid(Inner, Id) ->
    case lists:keyfind(Id, 1, supervisor:which_children(Inner)) of
        {Id, Pid, _, _} when is_pid(Pid) ->
            Pid;
        {Id, Other, _, _} ->
            Other;
        false ->
            undefined
    end.

exit_reason(normal) ->
    normal;
exit_reason(shutdown) ->
    shutdown;
exit_reason({shutdown, _} = Reason) ->
    Reason;
exit_reason(Reason) ->
    Reason.

stop_inner(Inner) when is_pid(Inner) ->
    case is_process_alive(Inner) of
        true ->
            try
                lists:foreach(fun({Id, _, _, _}) ->
                    _ = supervisor:terminate_child(Inner, Id),
                    _ = supervisor:delete_child(Inner, Id)
                end, supervisor:which_children(Inner))
            catch
                _:_ ->
                    ok
            end,
            exit(Inner, kill),
            ok;
        false ->
            ok
    end;
stop_inner(_) ->
    ok.

stop_shell(Shell) when is_pid(Shell) ->
    stop_quiet(Shell);
stop_shell(_) ->
    ok.

stop_quiet(Pid) when is_pid(Pid) ->
    try gen_server:stop(Pid, shutdown, infinity) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end;
stop_quiet(_) ->
    ok.

unregister_held() ->
    lists:foreach(fun(Name) ->
        case global:whereis_name(Name) of
            Pid when Pid =:= self() ->
                global:unregister_name(Name);
            _ ->
                ok
        end
    end, global:registered_names()).

ensure_pids() ->
    case ets:whereis(?PIDS) of
        undefined ->
            try ets:new(?PIDS, [named_table, public, set])
            catch
                error:badarg ->
                    ok
            end;
        _ ->
            ok
    end.

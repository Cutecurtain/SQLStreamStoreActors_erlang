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
%% directory. Children run under the inner `one_for_one` supervisor,
%% intensity 10, period 60. A later start appends `child_opened` in
%% the child start function. It does not call this process back.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_tree).

-behaviour(supervisor).

-export([
    start_link/0,
    start_front/0,
    start_pure/1,
    attach_shell/2,
    is_supervisor/1,
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-define(PIDS, sql_stream_store_actors_supervisor_pids).

%% Inner tree. Unchanged flags. The shell starts children here.
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    supervisor:start_link(?MODULE, []).

%% Registered process. Not linked to the caller. `start_supervised`
%% links after the shell is up.
-spec start_front() -> {ok, pid(), pid()} | {error, term()}.
start_front() ->
    case gen_server:start(?MODULE, front, []) of
        {ok, Sup} ->
            case gen_server:call(Sup, inner, infinity) of
                {ok, Inner} when is_pid(Inner) ->
                    {ok, Sup, Inner};
                Other ->
                    _ = stop_quiet(Sup),
                    {error, Other}
            end;
        ignore ->
            {error, ignore};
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
            {error, ignore};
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

%% One_for_one, intensity 10, period 60. No children yet. The shell
%% starts them after the claim. Do not fold here.
init([]) ->
    {ok, {#{strategy => one_for_one, intensity => 10, period => 60}, []}};
init(front) ->
    %% A supervisor traps exits. This process is linked to the inner
    %% tree and the shell. Without this, killing the tree kills the
    %% registered pid, and that kills the caller.
    process_flag(trap_exit, true),
    ensure_pids(),
    case supervisor:start_link(?MODULE, []) of
        {ok, Inner} ->
            ets:insert(?PIDS, {self(), true}),
            {ok, #{inner => Inner, shell => undefined}};
        {error, Reason} ->
            {stop, Reason}
    end;
init({pure, Opts}) ->
    process_flag(trap_exit, true),
    ensure_pids(),
    case supervisor:start_link(?MODULE, []) of
        {ok, Inner} ->
            ets:insert(?PIDS, {self(), true}),
            pure_boot(Opts#{tree => Inner, supervisor => self(), pure => true}, Inner);
        {error, Reason} ->
            {stop, Reason}
    end.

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
handle_info({'EXIT', Pid, _Reason}, #{inner := Pid, shell := Shell} = State) when is_pid(Shell) ->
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
    stop_inner(Inner),
    stop_shell(Shell),
    _ = ets:delete(?PIDS, self()),
    ok;
terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% Shell already applied `{error, already_open}` and quarantine.
%% `{ok, Pid}` is what `supervisor:start_child/2` returns.
%% Claim and the directory fold are in this init. A failed release
%% does not exit init.
pure_boot(Opts, Inner) ->
    case sql_stream_store_actors_runtime:boot(Opts) of
        {ok, State} ->
            State1 = release_quiet(State),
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

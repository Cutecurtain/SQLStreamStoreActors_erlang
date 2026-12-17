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

-export([
    start/1,
    install_directory/1,
    init/1,
    handle_continue/2,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

%% User module. All optional. `actors_pure` implements neither
%% `handle_call/3` nor `handle_event/2`. Missing `init/1` seeds the
%% args. The runtime calls it. It is not written. Missing
%% `handle_call/3` is `{error, bad_command}`.
-callback init(term()) -> {ok, term()} | {error, term()}.
-callback handle_event({binary(), term()}, term()) -> term().
-callback handle_call(term(), term(), term()) ->
    {reply, term(), [{binary(), term()}]} |
    {stop, term(), term(), [{binary(), term()}]}.
-callback handle_cast(term(), term()) -> {noreply, [{binary(), term()}]}.
-callback handle_info(term(), term()) -> {noreply, [{binary(), term()}]}.
-callback terminate(term(), term()) -> term().
%% Live handler state only. Not written. A restart still replays
%% through `handle_event/2`. Missing leaves the live state unchanged.
-callback code_change(term(), term(), term()) -> {ok, term()} | {error, term()}.

-optional_callbacks([
    init/1,
    handle_event/2,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

%% A supervisor with `handle_call/3` keeps this shell. One without
%% does not. The registered pid is the supervisor either way.
-spec start(map()) -> {ok, pid()} | ignore | {error, term()}.
start(Opts) ->
    case sql_stream_store_actors_runtime:has_call(maps:get(module, Opts, undefined)) of
        true ->
            start_with_shell(Opts);
        false ->
            sql_stream_store_actors_tree:start_pure(Opts)
    end.

start_with_shell(Opts) ->
    case sql_stream_store_actors_tree:start_front() of
        {ok, Sup, Inner} ->
            start_shell(Opts#{supervisor => Sup, tree => Inner}, Sup);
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
    {noreply, sql_stream_store_actors_runtime:release(State)}.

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
    user_terminate(Reason, State),
    sql_stream_store_actors_runtime:terminate(State).

%% The shell map is not the domain. Upgrade every user handler.
%% The directory handler is not a user callback.
code_change(OldVsn, State, Extra) ->
    case sql_stream_store_actors_runtime:code_change(State, OldVsn, Extra) of
        ok ->
            {ok, State};
        {error, Reason} ->
            {error, Reason}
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
    {reply, Reply, State};
applied({stop, Reason, Reply}, State) ->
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

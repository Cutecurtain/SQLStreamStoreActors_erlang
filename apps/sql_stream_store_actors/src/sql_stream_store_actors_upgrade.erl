%%%-------------------------------------------------------------------
%% @doc Pids the release handler must suspend before a purge.
%%
%% OTP caches a gen_server callback fun until `sys:resume`. The
%% release handler suspends a pid only when a walked supervisor lists
%% it with the module in `modules`. A supervisor actor's shell is not
%% a child, and actors are not children of the application supervisor.
%% This process is. It is not an OTP supervisor.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_upgrade).

-behaviour(gen_server).

-export([
    start_link/0,
    register/2,
    unregister/1,
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% A dead registry must not fail actor boot. `whereis` then call races
%% a shutdown; catch the exit.
-spec register(pid(), [module()]) -> ok.
register(Pid, Modules) when is_pid(Pid), is_list(Modules) ->
    call({register, Pid, Modules}).

-spec unregister(pid()) -> ok.
unregister(Pid) when is_pid(Pid) ->
    call({unregister, Pid}).

call(Request) ->
    try gen_server:call(?MODULE, Request, infinity) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

init([]) ->
    {ok, #{}}.

%% `worker`, not `supervisor`. Recursing from this list would walk the
%% user tree again. The application child spec still says supervisor,
%% so the release handler does recurse into this process.
handle_call(which_children, _From, State) ->
    {reply, children(State), State};
handle_call({register, Pid, Modules}, _From, State) when is_pid(Pid), is_list(Modules) ->
    {reply, ok, store(Pid, Modules, State)};
handle_call({unregister, Pid}, _From, State) when is_pid(Pid) ->
    {reply, ok, drop(Pid, State)};
%% A stray call must not drop the registry.
handle_call(_Request, _From, State) ->
    {reply, {error, bad_request}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'DOWN', Ref, process, Pid, _Reason}, State) ->
    {noreply, down(Pid, Ref, State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.

%% Library patch. No user callback.
code_change(_OldVsn, State, _Extra) ->
    ok = sql_stream_store_actors_runtime:drop_legacy_domain_table(),
    {ok, State}.

%% Keep the existing monitor. A second register only replaces the
%% modules.
store(Pid, Modules, State) ->
    case maps:find(Pid, State) of
        {ok, {Ref, _Old}} ->
            State#{Pid => {Ref, Modules}};
        error ->
            State#{Pid => {monitor(process, Pid), Modules}}
    end.

drop(Pid, State) ->
    case maps:take(Pid, State) of
        {{Ref, _Modules}, Rest} ->
            %% A DOWN already queued must not delete a later
            %% registration of this pid.
            demonitor(Ref, [flush]),
            Rest;
        error ->
            State
    end.

%% The ref must match. A DOWN for a monitor already dropped is not
%% this entry.
down(Pid, Ref, State) ->
    case maps:find(Pid, State) of
        {ok, {Ref, _Modules}} ->
            maps:remove(Pid, State);
        _ ->
            State
    end.

children(State) ->
    maps:fold(fun(Pid, {_Ref, Modules}, Acc) ->
        [{Pid, Pid, worker, Modules} | Acc]
    end, [], State).

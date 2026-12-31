%%%-------------------------------------------------------------------
%% @doc Application API for persisted actors.
%%
%% This module does not open a database and does not name a dialect.
%% Boot starts the store, optionally wraps it, starts the cursor
%% adapter against the same database, and passes both handles in.
%% Actor code calls `sql_stream_store:*` and does not branch.
%%
%% `start_link/1` reads the callback module's `behaviour` attribute,
%% and `behavior` the same way. Exactly one of
%% `sql_stream_store_actors_gen_server`,
%% `sql_stream_store_actors_gen_statem`,
%% `sql_stream_store_actors_supervisor`. Zero, two, or a missing
%% module is `{error, {start_failed, #{kind => <<"start_failed">>}}}`.
%% It is not an edge. `kind/0` is not called.
%%
%% One `start_supervised/1`. It resolves the shell the same way. If
%% that module is not loaded or does not export `start/1`, the same
%% `start_failed`. Otherwise `Shell:start(Opts)` (`gen_server:start` /
%% `gen_statem:start`, not `start_link`). Link only after `{ok, Pid}`,
%% then `gen_server:call(Pid, sync, infinity)`. A failed init does not
%% exit the caller. `{error, {already_started, Pid}}` from `start_link`
%% is `{already_started, Pid}`. `start_supervised` itself returns the
%% error tuple. The tree's `outcome/1` depends on
%% `{error, {already_started, Pid}}`.
%%
%% Callers do not name the shell. Calls are `gen_server:call` to the
%% pid or `{via, global, Id}` with the same request tuples:
%% `{command, Command}`, `{open_child, ChildId, Module, Args}`,
%% `{close_child, ChildId}`, `close`, `fold`, `version`, `directory`,
%% `which_children`, `sync`. A supervisor pid is the registered
%% process. `which_children/1` and `open_child/4` on it are
%% `supervisor:which_children/1` and `supervisor:start_child/2`.
%% `close_stream/2` and `claim/3` do not need a process.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors).

-export([
    start/2,
    stop/1,
    start_link/1,
    start_supervised/1,
    command/2,
    open_child/4,
    close_child/2,
    close/1,
    close_stream/2,
    fold/1,
    version/1,
    directory/1,
    which_children/1,
    claim/3,
    shred_tree/2,
    shred_tree/3
]).

-behaviour(application).

start(_StartType, _StartArgs) ->
    ok = sql_stream_store_actors_runtime:drop_legacy_domain_table(),
    sql_stream_store_actors_sup:start_link().

stop(_State) ->
    ok.

-spec start_link(map()) ->
    {ok, pid()} | {already_started, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case start_supervised(Opts) of
        {error, {already_started, Pid}} when is_pid(Pid) ->
            {already_started, Pid};
        Other ->
            Other
    end.

%% The tree child spec starts through this function. Do not copy it
%% into a shell.
-spec start_supervised(map()) -> {ok, pid()} | {error, term()}.
start_supervised(Opts) when is_map(Opts) ->
    case shell_for(Opts) of
        {ok, Shell} ->
            case Shell:start(Opts) of
                {ok, Pid} when is_pid(Pid) ->
                    link(Pid),
                    sync_started(Pid);
                {error, _} = Error ->
                    Error;
                Other ->
                    {error, Other}
            end;
        {error, start_failed} ->
            {error, {start_failed, #{kind => <<"start_failed">>}}}
    end.

shell_for(Opts) ->
    case maps:find(module, Opts) of
        {ok, Module} ->
            case sql_stream_store_actors_runtime:callback_shell(Module) of
                {ok, Shell} ->
                    case exports_start(Shell) of
                        true ->
                            {ok, Shell};
                        false ->
                            {error, start_failed}
                    end;
                {error, start_failed} ->
                    {error, start_failed}
            end;
        error ->
            {error, start_failed}
    end.

exports_start(Shell) ->
    case code:ensure_loaded(Shell) of
        {module, Shell} ->
            erlang:function_exported(Shell, start, 1);
        {error, _} ->
            false
    end.

sync_started(Pid) ->
    try gen_server:call(Pid, sync, infinity) of
        ok ->
            {ok, Pid}
    catch
        exit:Reason ->
            unlink(Pid),
            exit(Pid, shutdown),
            {error, Reason}
    end.

-spec command(pid() | binary(), term()) -> term().
command(Pid, Command) when is_pid(Pid) ->
    gen_server:call(Pid, {command, Command}, infinity);
command(Id, Command) when is_binary(Id) ->
    gen_server:call({via, global, Id}, {command, Command}, infinity).

-spec open_child(pid(), binary(), module(), term()) -> ok | {error, term()}.
open_child(Pid, ChildId, Module, Args) when is_pid(Pid), is_binary(ChildId), is_atom(Module) ->
    case sql_stream_store_actors_tree:is_supervisor(Pid) of
        true ->
            started(supervisor:start_child(Pid, {ChildId, {Module, Args}}));
        false ->
            gen_server:call(Pid, {open_child, ChildId, Module, Args}, infinity)
    end.

started({ok, _Pid}) ->
    ok;
started({ok, _Pid, _Info}) ->
    ok;
started({error, Reason}) ->
    {error, Reason};
started(Other) ->
    {error, Other}.

-spec close_child(pid(), binary()) -> ok | {error, term()}.
close_child(Pid, ChildId) when is_pid(Pid), is_binary(ChildId) ->
    gen_server:call(Pid, {close_child, ChildId}, infinity).

-spec close(pid()) -> ok | {error, term()}.
close(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, close, infinity).

%% Closing an already closed stream appends nothing.
-spec close_stream(sql_stream_store:store(), binary()) -> ok | {error, term()}.
close_stream(Store, Id) when is_binary(Id) ->
    sql_stream_store_actors_runtime:close_stream(Store, Id).

%% Behaviour-module handler state. Not the extras.
-spec fold(pid()) -> term().
fold(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, fold, infinity).

-spec version(pid()) -> integer().
version(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, version, infinity).

-spec directory(pid()) -> map().
directory(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, directory, infinity).

-spec which_children(pid()) -> [{term(), pid() | undefined, worker | supervisor, [module()]}].
which_children(Pid) when is_pid(Pid) ->
    case sql_stream_store_actors_tree:is_supervisor(Pid) of
        true ->
            supervisor:which_children(Pid);
        false ->
            gen_server:call(Pid, which_children, infinity)
    end.

-spec claim(sql_stream_store:store(), binary(), map()) ->
    ok | {already_started, pid()} | {error, term()}.
claim(Store, Id, Opts) when is_binary(Id), is_map(Opts) ->
    sql_stream_store_actors_runtime:claim(Store, Id, Opts).

%% Fold the directory, shred every child, then shred this stream.
%% Parent last. A failure leaves the parent readable so a retry can
%% fold it again. `crypto_shred` is idempotent, so a child that was
%% already shredded is not an error. This does not append
%% `child_closed`. A later start of the parent does that.
-spec shred_tree(sql_stream_store:store(), binary()) -> ok | {error, term()}.
shred_tree(Store, Id) when is_binary(Id) ->
    shred_tree(Store, Id, fun sql_stream_store_crypto:crypto_shred/2).

-spec shred_tree(sql_stream_store:store(), binary(), fun((sql_stream_store:store(), binary()) -> ok | {error, term()})) ->
    ok | {error, term()}.
shred_tree(Store, Id, Shred) when is_binary(Id), is_function(Shred, 2) ->
    case sql_stream_store_actors_io:page_size(#{}) of
        {error, _} = Error ->
            Error;
        {ok, Page} ->
            case sql_stream_store_actors_io:fold_forwards(
                Store,
                Id,
                0,
                Page,
                fun(Ms, Directory) -> sql_stream_store_actors_fold:directory(Ms, Directory) end,
                #{}
            ) of
                {error, shredded} ->
                    Shred(Store, Id);
                {error, _} = Error ->
                    Error;
                {ok, Directory, _Tip} ->
                    shred_children(Store, child_ids(Directory), Shred, Id)
            end
    end.

shred_children(_Store, [], Shred, Id) ->
    Shred(_Store, Id);
shred_children(Store, [Child | Rest], Shred, Id) ->
    case shred_tree(Store, Child, Shred) of
        ok ->
            shred_children(Store, Rest, Shred, Id);
        {error, _} = Error ->
            Error
    end.

child_ids(Directory) ->
    Ordered = lists:sort(fun({_, A}, {_, B}) ->
        maps:get(open_version, A, 0) =< maps:get(open_version, B, 0)
    end, maps:to_list(Directory)),
    [ChildId || {ChildId, _} <- Ordered].

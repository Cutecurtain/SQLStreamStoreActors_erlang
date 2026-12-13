%%%-------------------------------------------------------------------
%% @doc One process per actor. The fold is the state. The pid is not.
%%
%% `init` reads the tail before any forward read, then folds, then
%% registers, then appends the claim. A taken name stops without
%% appending. `wrong_expected_version` unregisters and stops.
%%
%% Quarantine release runs in `handle_continue`, after this process is
%% up. A failed release does not exit `init` and does not restart this
%% process.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_server).

-behaviour(gen_server).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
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
    claim/3
]).

-export([
    init/1,
    handle_continue/2,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-define(LEASE_MS, 60000).
-define(RENEW_MS, 30000).

-spec start_link(map()) ->
    {ok, pid()} | {already_started, pid()} | {error, term()}.
start_link(Opts) when is_map(Opts) ->
    case start_supervised(Opts) of
        {error, {already_started, Pid}} when is_pid(Pid) ->
            {already_started, Pid};
        Other ->
            Other
    end.

%% `gen_server:start/3` so a failed `init` does not exit the caller.
%% Link only after success. Supervisors trap exits; callers do not.
%%
%% Release runs in `handle_continue`, after `init` has returned, so a
%% failed release is not an exit of `init`. This call waits for that
%% continue. Otherwise `start_link` returns before the attempt appends.
-spec start_supervised(map()) -> {ok, pid()} | {error, term()}.
start_supervised(Opts) when is_map(Opts) ->
    case gen_server:start(?MODULE, Opts, []) of
        {ok, Pid} ->
            link(Pid),
            sync_started(Pid);
        {error, _} = Error ->
            Error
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
    gen_server:call(Pid, {open_child, ChildId, Module, Args}, infinity).

-spec close_child(pid(), binary()) -> ok | {error, term()}.
close_child(Pid, ChildId) when is_pid(Pid), is_binary(ChildId) ->
    gen_server:call(Pid, {close_child, ChildId}, infinity).

-spec close(pid()) -> ok | {error, term()}.
close(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, close, infinity).

%% Closing an already closed stream appends nothing.
-spec close_stream(sql_stream_store:store(), binary()) -> ok | {error, term()}.
close_stream(Store, Id) when is_binary(Id) ->
    case sql_stream_store_actors_io:tail(Store, Id) of
        {ok, {message, #stream_message{type = <<"closed">>}}} ->
            ok;
        {ok, not_found} ->
            ok;
        {ok, empty} ->
            append_closed(Store, Id, ?EXPECTED_VERSION_EMPTY_STREAM);
        {ok, {message, #stream_message{stream_version = Version}}} ->
            append_closed(Store, Id, Version);
        {error, shredded} ->
            ok;
        {error, _} = Error ->
            Error
    end.

-spec fold(pid()) -> term().
fold(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, fold, infinity).

-spec version(pid()) -> integer().
version(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, version, infinity).

-spec directory(pid()) -> map().
directory(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, directory, infinity).

-spec which_children(pid()) -> [{term(), pid() | undefined, worker, [module()]}].
which_children(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, which_children, infinity).

%% Challenger. During the lease this is `{error, wrong_expected_version}`
%% and it does not append. After the lease, with the name free, it
%% appends `taken_over` at the observed version.
-spec claim(sql_stream_store:store(), binary(), map()) ->
    ok | {already_started, pid()} | {error, term()}.
claim(Store, Id, Opts) when is_binary(Id), is_map(Opts) ->
    Lease = maps:get(lease_ms, Opts, ?LEASE_MS),
    ObservedAt = maps:get(observed_at, Opts, erlang:monotonic_time(millisecond)),
    Expected = maps:get(expected_version, Opts),
    Now = erlang:monotonic_time(millisecond),
    case Now - ObservedAt >= Lease of
        false ->
            {error, wrong_expected_version};
        true ->
            case global:whereis_name(Id) of
                Pid when is_pid(Pid) ->
                    {already_started, Pid};
                undefined ->
                    case sql_stream_store_actors_io:append(
                        Store, Id, Expected, <<"taken_over">>, claim_body()
                    ) of
                        {ok, _} ->
                            ok;
                        {error, _} = Error ->
                            Error
                    end
            end
    end.

init(Opts) ->
    case prepare(Opts) of
        {ok, State} ->
            {ok, State, {continue, release}};
        {stop, Reason} ->
            {stop, Reason}
    end.

handle_continue(release, State) ->
    Ids = maps:get(release_ids, State, []),
    State1 = release_all(Ids, State),
    {noreply, schedule_renew(State1#{release_ids => []})}.

release_all([], State) ->
    State;
release_all([Id | Rest], State) ->
    release_all(Rest, release_one(State, Id)).

handle_call(sync, _From, State) ->
    {reply, ok, State};
handle_call({command, Command}, _From, State) ->
    handle_command(Command, State);
handle_call({open_child, ChildId, Module, Args}, _From, State) ->
    handle_open(ChildId, Module, Args, State);
handle_call({close_child, ChildId}, _From, State) ->
    handle_close_child(ChildId, State);
handle_call(close, _From, State) ->
    handle_close(State);
handle_call(fold, _From, State) ->
    {reply, maps:get(domain, State), State};
handle_call(version, _From, State) ->
    {reply, maps:get(expected, State), State};
handle_call(directory, _From, State) ->
    {reply, maps:get(directory, State), State};
handle_call(which_children, _From, State) ->
    {reply, tree_children(State), State};
handle_call(_Request, _From, State) ->
    {reply, {error, bad_request}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(renew, State) ->
    case append_type(State, <<"renewed">>) of
        {ok, State1} ->
            {noreply, schedule_renew(State1)};
        {error, wrong_expected_version} ->
            lost(State),
            {stop, normal, State};
        {error, _Reason} ->
            {noreply, schedule_renew(State)}
    end;
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    cancel_renew(State),
    stop_tree(State),
    unregister_name(State),
    ok.

code_change(_Old, State, _Extra) ->
    {ok, State}.

prepare(Opts) ->
    State = normalize(Opts),
    case sql_stream_store_actors_id:validate(maps:get(id, State)) of
        {error, bad_id} ->
            {stop, bad_id};
        ok ->
            case load_module(maps:get(module, State)) of
                {ok, Module} ->
                    prepare_tail(State#{module => Module});
                {error, missing_module} ->
                    {stop, {start_failed, #{kind => <<"start_failed">>}}}
            end
    end.

normalize(Opts) ->
    #{
        store => maps:get(store, Opts),
        cursor => maps:get(cursor, Opts),
        id => maps:get(id, Opts),
        module => maps:get(module, Opts),
        args => maps:get(args, Opts, #{}),
        register => maps:get(register, Opts, global),
        lease_ms => maps:get(lease_ms, Opts, ?LEASE_MS),
        renew_ms => maps:get(renew_ms, Opts, ?RENEW_MS),
        reopen => maps:get(reopen, Opts, false),
        challenge => maps:get(challenge, Opts, false),
        observed_at => maps:get(observed_at, Opts, undefined),
        kind => edge,
        expected => ?EXPECTED_VERSION_NO_STREAM,
        domain => undefined,
        directory => #{},
        tree => undefined,
        registered => false,
        renew_timer => undefined,
        release_ids => []
    }.

prepare_tail(State) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_io:tail(Store, Id) of
        {error, shredded} ->
            {stop, shredded};
        {ok, {message, #stream_message{type = <<"closed">>}}} = Closed ->
            case maps:get(reopen, State) of
                true ->
                    continue_closed(State, Closed);
                false ->
                    {stop, closed}
            end;
        {ok, not_found} ->
            boot_fresh(State#{expected => ?EXPECTED_VERSION_NO_STREAM}, false);
        {ok, empty} ->
            boot_fresh(State#{expected => ?EXPECTED_VERSION_EMPTY_STREAM}, false);
        {ok, {version_only, Version}} ->
            boot_events(State#{expected => Version});
        {ok, {message, #stream_message{stream_version = Version}}} ->
            boot_events(State#{expected => Version});
        {error, Reason} ->
            {stop, Reason}
    end.

%% An explicit open of a closed id continues that stream. Recovery does
%% not set `reopen`. The tail was read first. The forward read is the
%% continuation, not a recovery of a closed stream.
continue_closed(State, {ok, {message, #stream_message{stream_version = Version}}}) ->
    case init_domain(State) of
        {error, init_failed} ->
            {stop, init_failed};
        {ok, State1} ->
            case fold_existing(State1#{expected => Version}, true) of
                {ok, State2} ->
                    finish(State2);
                {stop, _} = Stop ->
                    Stop
            end
    end.

boot_fresh(State, HasEvents) ->
    case init_domain(State) of
        {error, init_failed} ->
            {stop, init_failed};
        {ok, State1} ->
            finish(State1#{directory => #{}, release_ids => [], has_events => HasEvents})
    end.

boot_events(State) ->
    case init_domain(State) of
        {error, init_failed} ->
            {stop, init_failed};
        {ok, State1} ->
            case fold_existing(State1, false) of
                {ok, State2} ->
                    finish(State2);
                {stop, _} = Stop ->
                    Stop
            end
    end.

init_domain(State) ->
    Module = maps:get(module, State),
    Args = maps:get(args, State),
    Kind = kind_of(Module),
    case call_init(Module, Args) of
        {ok, Domain} ->
            {ok, State#{kind => Kind, domain => Domain}};
        {error, init_failed} ->
            {error, init_failed}
    end.

call_init(Module, Args) ->
    case exported(Module, init, 1) of
        false ->
            {ok, Args};
        true ->
            try Module:init(Args) of
                {ok, Domain} ->
                    {ok, Domain};
                {error, _} ->
                    {error, init_failed}
            catch
                _:_ ->
                    {error, init_failed}
            end
    end.

fold_existing(State, Reopen) ->
    case maps:get(kind, State) of
        supervisor ->
            fold_supervisor(State, Reopen);
        edge ->
            fold_edge(State)
    end.

fold_edge(State) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_io:read_forwards(Store, Id, ?STREAM_VERSION_START) of
        {error, shredded} ->
            {stop, shredded};
        {ok, Messages, _Tip} ->
            case sql_stream_store_actors_fold:apply_state(maps:get(module, State), Messages, maps:get(domain, State)) of
                {ok, Domain} ->
                    {ok, State#{domain => Domain, directory => #{}, release_ids => []}};
                {error, {fold_failed, Ref}} ->
                    case write_poison(State, maps:get(id, State), <<"fold_failed">>, Ref) of
                        {ok, _} ->
                            {stop, {fold_failed, Ref}};
                        Other ->
                            {stop, {poison_failed, Other}}
                    end
            end;
        {error, Reason} ->
            {stop, Reason}
    end.

fold_supervisor(State, _Reopen) ->
    case directory_read(State) of
        {error, Reason} ->
            {stop, Reason};
        {ok, Messages, Tip, HadRow} ->
            case sql_stream_store_actors_fold:directory(Messages) of
                {error, {fold_failed, Ref}} ->
                    case write_poison(State, maps:get(id, State), <<"fold_failed">>, Ref) of
                        {ok, _} ->
                            {stop, {fold_failed, Ref}};
                        Other ->
                            {stop, {poison_failed, Other}}
                    end;
                {ok, Directory} ->
                    State1 = State#{directory => Directory},
                    ok = write_bound(State1, HadRow, Directory, Tip),
                    case fold_own_state(State1) of
                        {ok, State2} ->
                            Release = quarantined_ids(Directory),
                            {ok, State2#{release_ids => Release}};
                        {stop, _} = Stop ->
                            Stop
                    end
            end
    end.

directory_read(State) ->
    Store = maps:get(store, State),
    Cursor = maps:get(cursor, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_cursor:read_cursor(Cursor, Id) of
        {error, _} = Error ->
            Error;
        {ok, none} ->
            forwards_from(Store, Id, ?STREAM_VERSION_START, none);
        {ok, {Version, _Pos} = Bound} ->
            case forwards_from(Store, Id, Version, Bound) of
                {ok, Messages, Tip, _} = Ok ->
                    case lies(Messages, Version) of
                        true ->
                            forwards_from(Store, Id, ?STREAM_VERSION_START, none);
                        false ->
                            {ok, Messages, Tip, Bound} = Ok,
                            Ok
                    end;
                {error, _} = Error ->
                    Error
            end
    end.

forwards_from(Store, Id, From, HadRow) ->
    case sql_stream_store_actors_io:read_forwards(Store, Id, From) of
        {ok, Messages, Tip} ->
            {ok, Messages, Tip, HadRow};
        {error, _} = Error ->
            Error
    end.

lies([#stream_message{stream_version = Version} | _], CursorVersion) when Version < CursorVersion ->
    true;
lies(_, _) ->
    false.

fold_own_state(State) ->
    Module = maps:get(module, State),
    case exported(Module, fold, 2) of
        false ->
            {ok, State};
        true ->
            Store = maps:get(store, State),
            Id = maps:get(id, State),
            case sql_stream_store_actors_io:read_forwards(Store, Id, ?STREAM_VERSION_START) of
                {error, shredded} ->
                    {stop, shredded};
                {ok, Messages, _Tip} ->
                    case sql_stream_store_actors_fold:apply_state(Module, Messages, maps:get(domain, State)) of
                        {ok, Domain} ->
                            {ok, State#{domain => Domain}};
                        {error, {fold_failed, Ref}} ->
                            write_poison(State, maps:get(id, State), <<"fold_failed">>, Ref),
                            {stop, {fold_failed, Ref}}
                    end;
                {error, Reason} ->
                    {stop, Reason}
            end
    end.

write_bound(State, HadRow, Directory, Tip) ->
    Cursor = maps:get(cursor, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_fold:oldest_bound(Directory) of
        none ->
            case Tip of
                {LastVersion, LastPosition} when is_integer(LastVersion), LastVersion >= 0 ->
                    store_bound(Cursor, Id, HadRow, LastVersion + 1, LastPosition);
                _ ->
                    ok
            end;
        {Version, Position} ->
            case HadRow of
                none ->
                    store_bound(Cursor, Id, none, Version, Position);
                {Stored, _} when Version > Stored ->
                    sql_stream_store_actors_cursor:update_cursor(Cursor, Id, Version, Position);
                _ ->
                    ok
            end
    end.

store_bound(Cursor, Id, none, Version, Position) ->
    case sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position) of
        ok ->
            ok;
        duplicate ->
            ok;
        {error, {missing_stream, _}} ->
            ok;
        {error, _} = Error ->
            Error
    end;
store_bound(Cursor, Id, {Stored, _}, Version, Position) when Version > Stored ->
    sql_stream_store_actors_cursor:update_cursor(Cursor, Id, Version, Position);
store_bound(_Cursor, _Id, _HadRow, _Version, _Position) ->
    ok.

finish(State) ->
    case block_challenge(State) of
        {stop, _} = Stop ->
            Stop;
        ok ->
            case register_name(State) of
                {already_started, Pid} ->
                    {stop, {already_started, Pid}};
                ok ->
                    case take_claim(State#{registered => true}) of
                        {ok, State1} ->
                            start_open(State1);
                        {error, wrong_expected_version} ->
                            unregister_name(State#{registered => true}),
                            {stop, wrong_expected_version};
                        {error, Reason} ->
                            unregister_name(State#{registered => true}),
                            {stop, Reason}
                    end
            end
    end.

block_challenge(#{challenge := true, lease_ms := Lease, observed_at := At}) when is_integer(At) ->
    Now = erlang:monotonic_time(millisecond),
    case Now - At >= Lease of
        true ->
            ok;
        false ->
            {stop, wrong_expected_version}
    end;
block_challenge(#{challenge := true}) ->
    {stop, wrong_expected_version};
block_challenge(_) ->
    ok.

take_claim(State) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_io:latest_claim(Store, Id) of
        {error, _} = Error ->
            Error;
        {ok, none} ->
            append_type(State, <<"claimed">>);
        {ok, #stream_message{}} ->
            append_type(State, <<"taken_over">>)
    end.

append_type(State, Type) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_io:append(Store, Id, maps:get(expected, State), Type, claim_body()) of
        {ok, #append_result{current_version = Version}} ->
            {ok, State#{expected => Version}};
        {error, _} = Error ->
            Error
    end.

start_open(#{kind := edge} = State) ->
    {ok, State};
start_open(State) ->
    case sql_stream_store_actors_tree:start_link() of
        {ok, Tree} ->
            State1 = State#{tree => Tree},
            Open = open_in_order(maps:get(directory, State1)),
            {ok, lists:foldl(fun({Id, Child}, Acc) -> start_open_one(Acc, Id, Child) end, State1, Open)};
        {error, Reason} ->
            {stop, Reason}
    end.

start_open_one(State, Id, Child) ->
    case child_tail(State, Id) of
        closed ->
            note_child_closed(State, Id);
        shredded ->
            note_child_closed(State, Id);
        _ ->
            start_open_child(State, Id, Child)
    end.

start_open_child(State, Id, Child) ->
    case outcome(start_child(State, Id, Child, false)) of
        {ok, _Pid} ->
            State;
        {running, _Pid} ->
            State;
        closed ->
            note_child_closed(State, Id);
        shredded ->
            note_child_closed(State, Id);
        {failed, Kind, Ref} ->
            quarantine_failed(State, Id, Kind, Ref)
    end.

release_one(State, Id) ->
    case child_tail(State, Id) of
        closed ->
            note_child_closed(State, Id);
        shredded ->
            note_child_closed(State, Id);
        _ ->
            release_start(State, Id)
    end.

release_start(State, Id) ->
    Child = maps:get(Id, maps:get(directory, State), #{}),
    case outcome(start_child(State, Id, Child, false)) of
        {ok, _Pid} ->
            note_released(State, Id);
        {running, _Pid} ->
            note_released(State, Id);
        closed ->
            note_child_closed(State, Id);
        shredded ->
            note_child_closed(State, Id);
        {failed, <<"fold_failed">>, _Ref} ->
            %% The child appends the reference before it stops with
            %% `fold_failed`. A second append is a second event for
            %% the same attempt. `poison_failed` is the path where it
            %% did not, and that is not this clause.
            State;
        {failed, Kind, Ref} ->
            write_poison(State, Id, Kind, Ref),
            State
    end.

start_child(State, Id, Child, Reopen) ->
    case sql_stream_store_actors_id:validate(Id) of
        {error, bad_id} ->
            {error, {start_failed, #{kind => <<"start_failed">>}}};
        ok ->
            case load_module(maps:get(module, Child, undefined)) of
                {error, missing_module} ->
                    {error, {start_failed, open_ref(Child, <<"start_failed">>)}};
                {ok, Module} ->
                    Opts = #{
                        store => maps:get(store, State),
                        cursor => maps:get(cursor, State),
                        id => Id,
                        module => Module,
                        args => maps:get(args, Child, #{}),
                        register => global,
                        lease_ms => maps:get(lease_ms, State),
                        renew_ms => maps:get(renew_ms, State),
                        reopen => Reopen
                    },
                    supervisor:start_child(maps:get(tree, State), child_spec(Id, Opts))
            end
    end.

outcome({ok, Pid}) ->
    {ok, Pid};
outcome({error, {already_started, Pid}}) ->
    {running, Pid};
outcome({error, already_present}) ->
    {running, undefined};
outcome({error, closed}) ->
    closed;
outcome({error, shredded}) ->
    shredded;
outcome({error, Reason}) ->
    case classify_start_error(Reason) of
        {fold_failed, Ref} ->
            {failed, <<"fold_failed">>, Ref};
        {init_failed, Ref} ->
            {failed, <<"init_failed">>, Ref};
        {start_failed, Ref} ->
            {failed, <<"start_failed">>, Ref};
        Other ->
            {failed, <<"start_failed">>, #{kind => <<"start_failed">>, detail => Other}}
    end.

classify_start_error({fold_failed, Ref}) when is_map(Ref) ->
    {fold_failed, Ref};
classify_start_error({init_failed, Ref}) when is_map(Ref) ->
    {init_failed, Ref};
classify_start_error(init_failed) ->
    {init_failed, #{kind => <<"init_failed">>}};
classify_start_error({start_failed, Ref}) when is_map(Ref) ->
    {start_failed, Ref};
classify_start_error({shutdown, Reason}) ->
    classify_start_error(Reason);
classify_start_error({{fold_failed, Ref}, _Stack}) when is_map(Ref) ->
    {fold_failed, Ref};
classify_start_error(Reason) ->
    Reason.

open_ref(Child, Kind) ->
    #{
        kind => Kind,
        version => maps:get(open_version, Child, undefined),
        message_id => maps:get(open_message_id, Child, undefined),
        position => maps:get(open_position, Child, undefined)
    }.

quarantine_failed(State, Id, Kind, Ref) ->
    case Kind of
        <<"fold_failed">> ->
            ok;
        _ ->
            write_poison(State, Id, Kind, Ref)
    end,
    case maps:get(status, maps:get(Id, maps:get(directory, State), #{}), open) of
        quarantined ->
            State;
        _ ->
            append_directory(State, <<"child_quarantined">>, Id, fun(Directory) ->
                Child = maps:get(Id, Directory, #{}),
                Directory#{Id => Child#{status => quarantined}}
            end)
    end.

note_released(State, Id) ->
    case maps:get(status, maps:get(Id, maps:get(directory, State), #{}), open) of
        quarantined ->
            append_directory(State, <<"child_released">>, Id, fun(Directory) ->
                Child = maps:get(Id, Directory, #{}),
                Directory#{Id => Child#{status => open}}
            end);
        _ ->
            State
    end.

note_child_closed(State, Id) ->
    case maps:get(status, maps:get(Id, maps:get(directory, State), #{}), open) of
        closed ->
            State;
        _ ->
            append_directory(State, <<"child_closed">>, Id, fun(Directory) ->
                Child = maps:get(Id, Directory, #{}),
                Directory#{Id => Child#{status => closed}}
            end)
    end.

write_poison(State, ChildId, Kind, Ref) ->
    Body = poison_body(ChildId, Kind, Ref),
    ErrorId = sql_stream_store_actors_id:error_id(ChildId),
    Store = maps:get(store, State),
    Expected = case sql_stream_store:read_stream_head_version(Store, ErrorId) of
        {ok, Version} when is_integer(Version), Version >= 0 ->
            Version;
        _ ->
            %% Head -1 is both a missing stream and an empty one.
            %% No-stream is the first write. Any covers the empty case.
            ?EXPECTED_VERSION_NO_STREAM
    end,
    MessageId = sql_stream_store_actors_io:message_id(),
    case sql_stream_store_actors_io:append_with_id(Store, ErrorId, Expected, <<"poison">>, Body, MessageId) of
        {ok, _} = Ok ->
            Ok;
        {error, _} ->
            sql_stream_store_actors_io:append_any(Store, ErrorId, <<"poison">>, Body)
    end.

poison_body(ChildId, Kind, Ref) when is_map(Ref) ->
    Base = #{
        <<"id_original">> => maps:get(id, Ref, ChildId),
        <<"kind">> => maps:get(kind, Ref, Kind)
    },
    put_field(put_field(put_field(Base,
        <<"stream_version">>, maps:get(version, Ref, undefined)),
        <<"message_id">>, maps:get(message_id, Ref, undefined)),
        <<"position">>, maps:get(position, Ref, undefined)).

put_field(Map, _Key, undefined) ->
    Map;
put_field(Map, Key, Value) ->
    Map#{Key => Value}.

append_directory(State, Type, ChildId, Fun) ->
    case append_directory_at(refresh_expected(State), Type, ChildId, Fun) of
        {ok, State1} ->
            State1;
        {error, wrong_expected_version} ->
            case append_directory_at(refresh_expected(State), Type, ChildId, Fun) of
                {ok, State1} ->
                    State1;
                _ ->
                    lost(State),
                    State
            end;
        {error, _} ->
            State
    end.

append_directory_at(State, Type, ChildId, Fun) ->
    case sql_stream_store_actors_io:append(
        maps:get(store, State),
        maps:get(id, State),
        maps:get(expected, State),
        Type,
        #{<<"id_original">> => ChildId}
    ) of
        {ok, #append_result{current_version = Version}} ->
            Directory = Fun(maps:get(directory, State)),
            {ok, State#{expected => Version, directory => Directory}};
        {error, _} ->
            case sql_stream_store_actors_io:append_any(
                maps:get(store, State),
                maps:get(id, State),
                Type,
                #{<<"id_original">> => ChildId}
            ) of
                {ok, #append_result{current_version = Version}} ->
                    Directory = Fun(maps:get(directory, State)),
                    {ok, State#{expected => Version, directory => Directory}};
                {error, _} = Error ->
                    Error
            end
    end.

%% The stream version is the fence. Re-read it before a directory append
%% so a claim that landed after the last local update is not a stale write.
refresh_expected(#{store := Store, id := Id} = State) ->
    case sql_stream_store:read_stream_head_version(Store, Id) of
        {ok, Version} when is_integer(Version), Version >= 0 ->
            State#{expected => Version};
        {ok, -1} ->
            State#{expected => ?EXPECTED_VERSION_EMPTY_STREAM};
        _ ->
            State
    end;
refresh_expected(State) ->
    State.

handle_command(Command, State) ->
    Module = maps:get(module, State),
    case exported(Module, handle_command, 2) of
        false ->
            {reply, {error, bad_command}, State};
        true ->
            try Module:handle_command(Command, maps:get(domain, State)) of
                {reply, Reply, []} ->
                    {reply, Reply, State};
                {reply, Reply, Events} when is_list(Events) ->
                    case append_states(State, Events) of
                        {ok, State1} ->
                            {reply, Reply, State1};
                        {error, wrong_expected_version} ->
                            lost(State),
                            {stop, normal, {error, wrong_expected_version}, State};
                        {error, Reason} ->
                            {reply, {error, Reason}, State}
                    end
            catch
                _:_ ->
                    {stop, command_failed, {error, command_failed}, State}
            end
    end.

append_states(State, Events) ->
    Typed = [{<<"state">>, Body} || Body <- Events],
    case sql_stream_store_actors_io:append_many(
        maps:get(store, State),
        maps:get(id, State),
        maps:get(expected, State),
        Typed
    ) of
        {ok, #append_result{current_version = Version}} ->
            case sql_stream_store_actors_fold:apply_state(
                maps:get(module, State),
                state_messages(maps:get(id, State), Events, Version),
                maps:get(domain, State)
            ) of
                {ok, Domain} ->
                    {ok, State#{expected => Version, domain => Domain}};
                {error, {fold_failed, _}} ->
                    %% The append committed. Do not apply a partial fold.
                    {error, fold_failed}
            end;
        {error, _} = Error ->
            Error
    end.

%% Apply only the events this command appended. Versions are the tail
%% of the new stream version. The fold does not re-read.
state_messages(Id, Events, Version) ->
    Count = length(Events),
    First = Version - Count + 1,
    {Messages, _} = lists:foldl(fun(Body, {Acc, V}) ->
        Message = #stream_message{
            stream_id = Id,
            message_id = sql_stream_store_actors_io:message_id(),
            stream_version = V,
            position = V,
            created_utc = 0,
            type = <<"state">>,
            json_data = sql_stream_store_actors_io:encode(Body),
            json_metadata = <<"{}">>
        },
        {[Message | Acc], V + 1}
    end, {[], First}, Events),
    lists:reverse(Messages).

handle_open(ChildId, Module, Args, State) ->
    case maps:get(kind, State) of
        edge ->
            {reply, {error, not_a_supervisor}, State};
        supervisor ->
            case sql_stream_store_actors_id:validate(ChildId) of
                {error, bad_id} = Error ->
                    {reply, Error, State};
                ok ->
                    case already_open(State, ChildId) of
                        true ->
                            {reply, {error, already_open}, State};
                        false ->
                            do_open(State, ChildId, Module, Args)
                    end
            end
    end.

already_open(State, ChildId) ->
    case maps:get(ChildId, maps:get(directory, State), undefined) of
        #{status := open} ->
            true;
        #{status := quarantined} ->
            true;
        _ ->
            false
    end.

do_open(State, ChildId, Module, Args) ->
    Body = #{
        <<"id_original">> => ChildId,
        <<"module">> => atom_to_binary(Module, utf8),
        <<"args">> => Args
    },
    case sql_stream_store_actors_io:append(
        maps:get(store, State),
        maps:get(id, State),
        maps:get(expected, State),
        <<"child_opened">>,
        Body
    ) of
        {error, wrong_expected_version} ->
            lost(State),
            {stop, normal, {error, wrong_expected_version}, State};
        {error, Reason} ->
            {reply, {error, Reason}, State};
        {ok, #append_result{current_version = Version, current_position = Position} = Result} ->
            State1 = State#{expected => Version},
            ok = insert_cursor_once(State1, Result),
            Child = #{
                status => open,
                open_version => Version,
                open_position => Position,
                open_message_id => undefined,
                module => Module,
                args => Args
            },
            Directory = maps:get(directory, State1),
            State2 = ensure_tree(State1#{directory => Directory#{ChildId => Child}}),
            _ = continue_closed_stream(maps:get(store, State2), ChildId),
            case outcome(start_child(State2, ChildId, Child#{module => Module}, false)) of
                {ok, _Pid} ->
                    {reply, ok, State2};
                {running, _Pid} ->
                    {reply, ok, State2};
                closed ->
                    {reply, {error, closed}, note_child_closed(State2, ChildId)};
                shredded ->
                    {reply, {error, shredded}, note_child_closed(State2, ChildId)};
                {failed, Kind, Ref} ->
                    {reply, {error, Kind}, quarantine_failed(State2, ChildId, Kind, Ref)}
            end
    end.

insert_cursor_once(State, #append_result{current_version = Version, current_position = Position}) ->
    Cursor = maps:get(cursor, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_cursor:read_cursor(Cursor, Id) of
        {ok, none} ->
            case sql_stream_store_actors_cursor:insert_cursor(Cursor, Id, Version, Position) of
                ok ->
                    ok;
                duplicate ->
                    ok;
                {error, {missing_stream, _}} ->
                    ok;
                {error, _} = Error ->
                    Error
            end;
        {ok, {_Version, _Position}} ->
            ok;
        {error, _} = Error ->
            Error
    end.

ensure_tree(#{tree := Tree} = State) when is_pid(Tree) ->
    State;
ensure_tree(State) ->
    {ok, Tree} = sql_stream_store_actors_tree:start_link(),
    State#{tree => Tree}.

handle_close_child(ChildId, State) ->
    case close_one(State, ChildId) of
        {ok, State1} ->
            {reply, ok, State1};
        {error, wrong_expected_version} ->
            lost(State),
            {stop, normal, {error, wrong_expected_version}, State};
        {error, Reason} ->
            {reply, {error, Reason}, State}
    end.

close_one(State, ChildId) ->
    case append_child_closed_event(State, ChildId) of
        {ok, Expected} ->
            stop_otp_child(State, ChildId),
            case maps:get(status, maps:get(ChildId, maps:get(directory, State), #{}), open) of
                closed ->
                    {ok, State};
                _ ->
                    case append_directory(State#{expected => Expected}, <<"child_closed">>, ChildId, fun(Directory) ->
                        Child = maps:get(ChildId, Directory, #{}),
                        Directory#{ChildId => Child#{status => closed}}
                    end) of
                        #{expected := _} = State1 ->
                            {ok, State1};
                        _ ->
                            {error, wrong_expected_version}
                    end
            end;
        {error, _} = Error ->
            Error
    end.

append_child_closed_event(State, ChildId) ->
    Store = maps:get(store, State),
    case sql_stream_store_actors_io:tail(Store, ChildId) of
        {ok, {message, #stream_message{type = <<"closed">>}}} ->
            {ok, maps:get(expected, State)};
        {error, shredded} ->
            {ok, maps:get(expected, State)};
        {ok, not_found} ->
            case append_closed(Store, ChildId, ?EXPECTED_VERSION_NO_STREAM) of
                ok ->
                    {ok, maps:get(expected, State)};
                {error, _} = Error ->
                    Error
            end;
        {ok, empty} ->
            case append_closed(Store, ChildId, ?EXPECTED_VERSION_EMPTY_STREAM) of
                ok ->
                    {ok, maps:get(expected, State)};
                {error, _} = Error ->
                    Error
            end;
        {ok, {message, #stream_message{stream_version = Version}}} ->
            case append_closed(Store, ChildId, Version) of
                ok ->
                    {ok, maps:get(expected, State)};
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

%% An explicit open of a closed stream appends `claimed` so the tail is
%% no longer `closed`, then starts. Recovery does not do this. The
%% child's fold still includes the old state.
continue_closed_stream(Store, ChildId) ->
    case sql_stream_store_actors_io:tail(Store, ChildId) of
        {ok, {message, #stream_message{type = <<"closed">>, stream_version = Version}}} ->
            sql_stream_store_actors_io:append(Store, ChildId, Version, <<"claimed">>, claim_body());
        _ ->
            ok
    end.

append_closed(Store, Id, Expected) ->
    case sql_stream_store_actors_io:append(Store, Id, Expected, <<"closed">>, #{}) of
        {ok, _} ->
            ok;
        {error, _} = Error ->
            Error
    end.

handle_close(State) ->
    case sql_stream_store_actors_io:tail(maps:get(store, State), maps:get(id, State)) of
        {ok, {message, #stream_message{type = <<"closed">>}}} ->
            {stop, normal, ok, State};
        _ ->
            State1 = close_children(State),
            case sql_stream_store_actors_io:append(
                maps:get(store, State1),
                maps:get(id, State1),
                maps:get(expected, State1),
                <<"closed">>,
                #{}
            ) of
                {ok, _} ->
                    {stop, normal, ok, State1};
                {error, wrong_expected_version} ->
                    lost(State1),
                    {stop, normal, {error, wrong_expected_version}, State1};
                {error, Reason} ->
                    {reply, {error, Reason}, State1}
            end
    end.

close_children(State) ->
    Ids = [Id || {Id, #{status := Status}} <- maps:to_list(maps:get(directory, State)), Status =/= closed],
    lists:foldl(fun(Id, Acc) ->
        case close_one(Acc, Id) of
            {ok, Acc1} ->
                Acc1;
            {error, _} ->
                Acc
        end
    end, State, Ids).

stop_otp_child(#{tree := Tree}, Id) when is_pid(Tree) ->
    _ = supervisor:terminate_child(Tree, Id),
    _ = supervisor:delete_child(Tree, Id),
    ok;
stop_otp_child(_, _) ->
    ok.

lost(State) ->
    stop_tree(State),
    unregister_name(State),
    ok.

stop_tree(#{tree := Tree}) when is_pid(Tree) ->
    case is_process_alive(Tree) of
        true ->
            try supervisor:which_children(Tree) of
                Children ->
                    lists:foreach(fun({Id, _, _, _}) ->
                        _ = supervisor:terminate_child(Tree, Id),
                        _ = supervisor:delete_child(Tree, Id)
                    end, Children)
            catch
                _:_ ->
                    ok
            end,
            unlink(Tree),
            exit(Tree, shutdown),
            ok;
        false ->
            ok
    end;
stop_tree(_) ->
    ok.

tree_children(#{tree := Tree}) when is_pid(Tree) ->
    case is_process_alive(Tree) of
        true ->
            supervisor:which_children(Tree);
        false ->
            []
    end;
tree_children(_) ->
    [].

schedule_renew(#{renew_ms := Ms} = State) when is_integer(Ms), Ms > 0 ->
    cancel_renew(State),
    Ref = erlang:send_after(Ms, self(), renew),
    State#{renew_timer => Ref};
schedule_renew(State) ->
    State.

cancel_renew(#{renew_timer := Ref}) when is_reference(Ref) ->
    _ = erlang:cancel_timer(Ref),
    ok;
cancel_renew(_) ->
    ok.

register_name(#{register := none}) ->
    ok;
register_name(#{register := {local, Name}}) when is_atom(Name) ->
    try register(Name, self()) of
        true ->
            ok
    catch
        error:_ ->
            {already_started, whereis(Name)}
    end;
register_name(#{register := global, id := Id}) ->
    case global:whereis_name(Id) of
        Pid when is_pid(Pid) ->
            {already_started, Pid};
        undefined ->
            case global:register_name(Id, self()) of
                yes ->
                    ok;
                no ->
                    {already_started, global:whereis_name(Id)}
            end
    end.

unregister_name(#{registered := true, register := global, id := Id}) ->
    case global:whereis_name(Id) of
        Pid when Pid =:= self() ->
            global:unregister_name(Id),
            ok;
        _ ->
            ok
    end;
unregister_name(#{registered := true, register := {local, Name}}) when is_atom(Name) ->
    case whereis(Name) of
        Pid when Pid =:= self() ->
            erlang:unregister(Name),
            ok;
        _ ->
            ok
    end;
unregister_name(_) ->
    ok.

child_tail(State, Id) ->
    case sql_stream_store_actors_io:tail(maps:get(store, State), Id) of
        {ok, {message, #stream_message{type = <<"closed">>}}} ->
            closed;
        {error, shredded} ->
            shredded;
        _ ->
            open
    end.

child_spec(Id, Opts) ->
    #{
        id => Id,
        start => {?MODULE, start_supervised, [Opts]},
        restart => transient,
        shutdown => 5000,
        type => worker,
        modules => [?MODULE]
    }.

open_in_order(Directory) ->
    Open = [{Id, Child} || {Id, #{status := open} = Child} <- maps:to_list(Directory)],
    lists:sort(fun({_, A}, {_, B}) ->
        maps:get(open_version, A, 0) =< maps:get(open_version, B, 0)
    end, Open).

quarantined_ids(Directory) ->
    [Id || {Id, #{status := quarantined}} <- maps:to_list(Directory)].

kind_of(Module) ->
    case exported(Module, kind, 0) of
        true ->
            case Module:kind() of
                supervisor ->
                    supervisor;
                _ ->
                    edge
            end;
        false ->
            edge
    end.

load_module(Mod) when is_atom(Mod) ->
    case code:ensure_loaded(Mod) of
        {module, Mod} ->
            {ok, Mod};
        {error, _} ->
            {error, missing_module}
    end;
load_module(Bin) when is_binary(Bin) ->
    try binary_to_existing_atom(Bin, utf8) of
        Mod ->
            load_module(Mod)
    catch
        error:badarg ->
            {error, missing_module}
    end;
load_module(_) ->
    {error, missing_module}.

exported(Module, Fun, Arity) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity).

claim_body() ->
    #{<<"node">> => atom_to_binary(node(), utf8)}.

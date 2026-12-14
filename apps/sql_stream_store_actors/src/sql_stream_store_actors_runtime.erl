%%%-------------------------------------------------------------------
%% @doc Shared actor runtime. Not a process.
%%
%% Shell contract. Later shells call this and do not edit it.
%%
%% `Shell:start/1` is `gen_server:start(Shell, Opts, [])` or
%% `gen_statem:start(Shell, Opts, [])` with no name and no link.
%%
%% Shell `init` calls `boot/1`. `{ok, State}` becomes
%% `{ok, State, {continue, release}}`. `{stop, Reason}` becomes
%% `{stop, Reason}`.
%%
%% `handle_continue(release, State)` calls `release/1`. Sync is a
%% normal call, so it runs after continue. Reply `ok` to `sync`.
%% No other work.
%%
%% `handle_info({gen_event_EXIT, _, Reason}, State)` stops the shell.
%% `on_handler_exit/2` is that stop.
%%
%% `handle_info(renew, State)` calls `renew/1`. `{ok, State}` and
%% `{reschedule, State}` stay up. `{lost, State}` is `{stop, normal, State}`.
%%
%% A shell reads handler state with `handler_state/1`, calls the user
%% callback, then `append_facts/2`. It does not reply success if
%% `append_facts` returns a stop. `{stop, normal, {error,
%% wrong_expected_version}, State}` is the gen_server stop-and-reply.
%% `{stop, {fold_failed, Ref}, State}` stops without a success reply
%% and does not write poison. The next boot does.
%%
%% `open_child/4`, `close_child/2`, and `close/1` return the same
%% reply and stop tuples the server used. A gen_server shell returns
%% the tuple. A gen_statem shell translates it.
%%
%% `fold` replies with `handler_state/1`. That is the behaviour
%% module only, not extras. `version`, `directory`, and
%% `which_children` reply with those functions.
%%
%% Request tuples, unchanged: `{command, Command}`,
%% `{open_child, ChildId, Module, Args}`, `{close_child, ChildId}`,
%% `close`, `fold`, `version`, `directory`, `which_children`, `sync`.
%%
%% `directory/1` is the only read. It reads the directory handler
%% when that handler is installed. An edge has no handler, so the
%% call is #{}. Cursor bounds and child start use that read. Do not
%% keep a second map.
%%
%% The library does not write type `<<"state">>`. `kind/0` and
%% `fold/2` are not called.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_runtime).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    boot/1,
    release/1,
    append_facts/2,
    handler_state/1,
    version/1,
    directory/1,
    which_children/1,
    open_child/4,
    close_child/2,
    close/1,
    renew/1,
    on_handler_exit/2,
    terminate/1,
    close_stream/2,
    claim/3,
    child_spec/2,
    callback_shell/1,
    code_change/3
]).

-define(LEASE_MS, 60000).
-define(RENEW_MS, 30000).
-define(BEHAVIOUR_HANDLER, {sql_stream_store_actors_handler, behaviour}).

-spec boot(map()) -> {ok, map()} | {stop, term()}.
boot(Opts) when is_map(Opts) ->
    prepare(Opts).

-spec release(map()) -> map().
release(State) ->
    Ids = maps:get(release_ids, State, []),
    State1 = release_all(Ids, State),
    schedule_renew(State1#{release_ids => []}).

-spec append_facts(map(), [{binary(), term()}]) ->
    {ok, map()} |
    {error, reserved_type} |
    {error, term()} |
    {stop, term(), map()} |
    {stop, normal, {error, wrong_expected_version}, map()}.
append_facts(State, []) ->
    {ok, State};
append_facts(State, Events) when is_list(Events) ->
    case lists:any(fun({Type, _Body}) -> reserved(maps:get(kind, State), Type) end, Events) of
        true ->
            {error, reserved_type};
        false ->
            append_user(State, Events)
    end.

-spec handler_state(map()) -> term().
handler_state(#{manager := Manager}) when is_pid(Manager) ->
    gen_event:call(Manager, ?BEHAVIOUR_HANDLER, state, infinity).

-spec version(map()) -> integer().
version(State) ->
    maps:get(expected, State).

%% Only read. The directory handler owns the map. No handler is #{}.
%% Do not fork the rules.
-spec directory(map()) -> map().
directory(#{manager := Manager}) when is_pid(Manager) ->
    try gen_event:call(Manager, sql_stream_store_actors_directory:handler_id(), state, infinity) of
        Directory when is_map(Directory) ->
            Directory;
        _ ->
            #{}
    catch
        _:_ ->
            #{}
    end;
directory(_) ->
    #{}.

-spec which_children(map()) -> [{term(), pid() | undefined, worker, [module()]}].
which_children(State) ->
    tree_children(State).

-spec open_child(map(), binary(), module(), term()) ->
    {reply, term(), map()} | {stop, normal, term(), map()}.
open_child(State, ChildId, Module, Args) ->
    handle_open(ChildId, Module, Args, State).

-spec close_child(map(), binary()) ->
    {reply, term(), map()} | {stop, normal, term(), map()}.
close_child(State, ChildId) ->
    handle_close_child(ChildId, State).

-spec close(map()) ->
    {reply, term(), map()} | {stop, normal, term(), map()}.
close(State) ->
    handle_close(State).

-spec renew(map()) -> {ok, map()} | {lost, map()} | {reschedule, map()}.
renew(State) ->
    case append_type(State, <<"renewed">>) of
        {ok, State1} ->
            {ok, schedule_renew(State1)};
        {error, wrong_expected_version} ->
            lost(State),
            {lost, State};
        {error, _Reason} ->
            {reschedule, schedule_renew(State)}
    end.

-spec on_handler_exit(term(), map()) -> {stop, term(), map()}.
on_handler_exit(Reason, State) ->
    {stop, exit_reason(Reason), State}.

-spec terminate(map()) -> ok.
terminate(State) ->
    cancel_renew(State),
    stop_tree(State),
    unregister_name(State),
    stop_manager(State),
    ok.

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

-spec child_spec(term(), map()) -> map().
child_spec(Id, Opts) ->
    Modules = case callback_shell(maps:get(module, Opts, undefined)) of
        {ok, Shell} ->
            [Shell];
        {error, start_failed} ->
            [sql_stream_store_actors]
    end,
    #{
        id => Id,
        start => {sql_stream_store_actors, start_supervised, [Opts]},
        restart => transient,
        shutdown => 5000,
        type => worker,
        modules => Modules
    }.

%% Live user handlers only. Not written. The directory handler is not
%% a user callback. A missing `code_change` leaves that handler. A
%% failure does not roll back handlers already changed.
-spec code_change(map(), term(), term()) -> ok | {error, term()}.
code_change(#{manager := Manager}, OldVsn, Extra) when is_pid(Manager) ->
    Ids = user_handler_ids(gen_event:which_handlers(Manager)),
    change_handlers(Manager, Ids, OldVsn, Extra);
code_change(_State, _OldVsn, _Extra) ->
    ok.

user_handler_ids(Ids) ->
    User = [Id || Id <- Ids, user_handler(Id)],
    case lists:member(?BEHAVIOUR_HANDLER, User) of
        true ->
            [?BEHAVIOUR_HANDLER | User -- [?BEHAVIOUR_HANDLER]];
        false ->
            User
    end.

user_handler({sql_stream_store_actors_handler, _}) ->
    true;
user_handler(_) ->
    false.

change_handlers(_Manager, [], _OldVsn, _Extra) ->
    ok;
change_handlers(Manager, [Id | Rest], OldVsn, Extra) ->
    case gen_event:call(Manager, Id, {code_change, OldVsn, Extra}, infinity) of
        ok ->
            change_handlers(Manager, Rest, OldVsn, Extra);
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, Other}
    end.

-spec callback_shell(term()) -> {ok, module()} | {error, start_failed}.
callback_shell(Module) ->
    case load_module(Module) of
        {ok, Mod} ->
            case unique_shells(Mod) of
                [Shell] ->
                    {ok, Shell};
                _ ->
                    {error, start_failed}
            end;
        {error, missing_module} ->
            {error, start_failed}
    end.

prepare(Opts) ->
    State = normalize(Opts),
    case sql_stream_store_actors_id:validate(maps:get(id, State)) of
        {error, bad_id} ->
            {stop, bad_id};
        ok ->
            case load_module(maps:get(module, State)) of
                {ok, Module} ->
                    case callback_shell(Module) of
                        {ok, Behaviour} ->
                            Kind = kind_of(Behaviour),
                            prepare_tail(State#{
                                module => Module,
                                behaviour => Behaviour,
                                kind => Kind,
                                drop => user_drop(Kind)
                            });
                        {error, start_failed} ->
                            {stop, {start_failed, #{kind => <<"start_failed">>}}}
                    end;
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
        handlers => maps:get(handlers, Opts, []),
        register => maps:get(register, Opts, global),
        lease_ms => maps:get(lease_ms, Opts, ?LEASE_MS),
        renew_ms => maps:get(renew_ms, Opts, ?RENEW_MS),
        reopen => maps:get(reopen, Opts, false),
        challenge => maps:get(challenge, Opts, false),
        observed_at => maps:get(observed_at, Opts, undefined),
        kind => edge,
        expected => ?EXPECTED_VERSION_NO_STREAM,
        tree => undefined,
        registered => false,
        renew_timer => undefined,
        release_ids => [],
        manager => undefined,
        drop => lease_types()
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
            boot_fresh(State#{expected => ?EXPECTED_VERSION_NO_STREAM});
        {ok, empty} ->
            boot_fresh(State#{expected => ?EXPECTED_VERSION_EMPTY_STREAM});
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
    case install_handlers(State) of
        {stop, _} = Stop ->
            Stop;
        {ok, State1} ->
            case fold_existing(State1#{expected => Version}, true) of
                {ok, State2} ->
                    finish(State2);
                {stop, _} = Stop ->
                    Stop
            end
    end.

boot_fresh(State) ->
    case install_handlers(State) of
        {stop, _} = Stop ->
            Stop;
        {ok, State1} ->
            finish(State1#{release_ids => []})
    end.

boot_events(State) ->
    case install_handlers(State) of
        {stop, _} = Stop ->
            Stop;
        {ok, State1} ->
            case fold_existing(State1, false) of
                {ok, State2} ->
                    finish(State2);
                {stop, _} = Stop ->
                    Stop
            end
    end.

%% Manager before the claim append. Seed before notify. `init/1` is
%% the seed. It is not written. A restart calls `init/1` again.
install_handlers(State) ->
    case seed_all(State) of
        {stop, _} = Stop ->
            Stop;
        {ok, Seeds} ->
            case gen_event:start_link() of
                {ok, Manager} ->
                    add_all(State#{manager => Manager}, Seeds);
                {error, Reason} ->
                    {stop, Reason}
            end
    end.

seed_all(State) ->
    Module = maps:get(module, State),
    case call_init(Module, maps:get(args, State), maps:get(behaviour, State)) of
        {error, init_failed} ->
            {stop, init_failed};
        {ok, Seed} ->
            case seed_extras(maps:get(handlers, State), []) of
                {ok, Extras} ->
                    {ok, [{behaviour, Module, Seed} | Extras]};
                {stop, _} = Stop ->
                    Stop
            end
    end.

seed_extras([], Acc) ->
    {ok, lists:reverse(Acc)};
seed_extras([Spec | Rest], Acc) ->
    case handler_spec(Spec) of
        error ->
            {stop, {start_failed, #{kind => <<"start_failed">>}}};
        {ok, {Module, Args}} ->
            case load_module(Module) of
                {error, missing_module} ->
                    {stop, {start_failed, #{kind => <<"start_failed">>}}};
                {ok, Module} ->
                    case call_init(Module, Args, extra) of
                        {error, init_failed} ->
                            {stop, init_failed};
                        {ok, Seed} ->
                            seed_extras(Rest, [{extra, Module, Seed} | Acc])
                    end
            end
    end;
seed_extras(_NotAList, _Acc) ->
    {stop, {start_failed, #{kind => <<"start_failed">>}}}.

handler_spec(Module) when is_atom(Module) ->
    {ok, {Module, #{}}};
handler_spec({Module, Args}) when is_atom(Module) ->
    {ok, {Module, Args}};
handler_spec(_) ->
    error.

%% `sql_stream_store_actors_gen_statem` seeds `{StateName, Data}`.
%% The other two seed the `{ok, Domain}` term. Missing `init/1`
%% seeds the args. Do not call `kind/0`.
call_init(Module, Args, Behaviour) ->
    case exported(Module, init, 1) of
        false ->
            {ok, Args};
        true ->
            try Module:init(Args) of
                {ok, StateName, Data} when Behaviour =:= sql_stream_store_actors_gen_statem ->
                    {ok, {StateName, Data}};
                {ok, Domain} when Behaviour =/= sql_stream_store_actors_gen_statem ->
                    {ok, Domain};
                {error, _} ->
                    {error, init_failed};
                _ ->
                    {error, init_failed}
            catch
                _:_ ->
                    {error, init_failed}
            end
    end.

add_all(State, Seeds) ->
    case add_seeds(maps:get(manager, State), maps:get(drop, State), Seeds, 0) of
        ok ->
            maybe_install_directory(State);
        {error, _} ->
            {stop, init_failed}
    end.

%% After the manager starts, before the directory fold. Edges do not
%% call it. The behaviour does not add the handler twice.
maybe_install_directory(#{kind := supervisor, manager := Manager} = State) ->
    case sql_stream_store_actors_supervisor:install_directory(Manager) of
        ok ->
            {ok, State};
        _ ->
            {stop, init_failed}
    end;
maybe_install_directory(State) ->
    {ok, State}.

add_seeds(_Manager, _Drop, [], _N) ->
    ok;
add_seeds(Manager, Drop, [{behaviour, Module, Seed} | Rest], N) ->
    case add_one(Manager, Module, Seed, Drop, behaviour) of
        ok ->
            add_seeds(Manager, Drop, Rest, N);
        Error ->
            Error
    end;
add_seeds(Manager, Drop, [{extra, Module, Seed} | Rest], N) ->
    case add_one(Manager, Module, Seed, Drop, {extra, N}) of
        ok ->
            add_seeds(Manager, Drop, Rest, N + 1);
        Error ->
            Error
    end.

add_one(Manager, Module, Seed, Drop, Id) ->
    Args = #{module => Module, state => Seed, drop => Drop},
    case gen_event:add_sup_handler(Manager, {sql_stream_store_actors_handler, Id}, Args) of
        ok ->
            ok;
        _ ->
            {error, init_failed}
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
            case replay(State, Messages, check) of
                {ok, State1} ->
                    {ok, State1#{release_ids => []}};
                {stop, _} = Stop ->
                    Stop
            end;
        {error, Reason} ->
            {stop, Reason}
    end.

fold_supervisor(State, _Reopen) ->
    case directory_read(State) of
        {error, Reason} ->
            {stop, Reason};
        {ok, Messages, Tip, HadRow} ->
            %% The handler is the applier. Do not store a shell map.
            %% Do not apply the version-0 domain batch here.
            case apply_directory(State, Messages) of
                {error, {fold_failed, Ref}} ->
                    case write_poison(State, maps:get(id, State), <<"fold_failed">>, Ref) of
                        {ok, _} ->
                            {stop, {fold_failed, Ref}};
                        Other ->
                            {stop, {poison_failed, Other}}
                    end;
                {error, Reason} ->
                    {stop, Reason};
                {ok, Directory} ->
                    ok = write_bound(State, HadRow, Directory, Tip),
                    case fold_own_state(State) of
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

%% Domain read is a separate forward read from version 0. Skip it
%% when `handle_event/2` is missing and there are no extra handlers,
%% so actors_pure does not do the version-0 read. Extras are replayed
%% on this read, so they still need it.
fold_own_state(State) ->
    case domain_read(State) of
        false ->
            {ok, State};
        true ->
            Store = maps:get(store, State),
            Id = maps:get(id, State),
            case sql_stream_store_actors_io:read_forwards(Store, Id, ?STREAM_VERSION_START) of
                {error, shredded} ->
                    {stop, shredded};
                {ok, Messages, _Tip} ->
                    replay(State, Messages, ignore);
                {error, Reason} ->
                    {stop, Reason}
            end
    end.

domain_read(State) ->
    exported(maps:get(module, State), handle_event, 2) orelse extra_handlers(State).

extra_handlers(#{handlers := List}) when is_list(List), List =/= [] ->
    true;
extra_handlers(_) ->
    false.

%% Boot replay writes poison once. `check` is the edge path: a failed
%% poison write is `poison_failed`. `ignore` is the supervisor domain
%% path: the poison result is not the stop reason.
replay(State, [], _Poison) ->
    {ok, State};
replay(State, Messages, Poison) ->
    case notify(State, Messages) of
        ok ->
            {ok, State};
        {fold_failed, Ref} ->
            stop_poison(State, Ref, Poison);
        {handler_exit, Reason} ->
            {stop, Reason}
    end.

stop_poison(State, Ref, check) ->
    case write_poison(State, maps:get(id, State), <<"fold_failed">>, Ref) of
        {ok, _} ->
            {stop, {fold_failed, Ref}};
        Other ->
            {stop, {poison_failed, Other}}
    end;
stop_poison(State, Ref, ignore) ->
    _ = write_poison(State, maps:get(id, State), <<"fold_failed">>, Ref),
    {stop, {fold_failed, Ref}}.

%% `sync_notify` returns `ok` even if a handler crashes. The EXIT is
%% already in this mailbox. Drain it before the shell replies.
notify(#{manager := Manager}, Messages) when is_pid(Manager) ->
    ok = gen_event:sync_notify(Manager, Messages),
    case drain_exits() of
        [] ->
            ok;
        Reasons ->
            case first_fold_failed(Reasons) of
                {ok, Ref} ->
                    {fold_failed, Ref};
                none ->
                    {handler_exit, hd(Reasons)}
            end
    end.

drain_exits() ->
    receive
        {gen_event_EXIT, _Handler, Reason} ->
            [Reason | drain_exits()]
    after 0 ->
        []
    end.

first_fold_failed([{fold_failed, Ref} | _]) when is_map(Ref) ->
    {ok, Ref};
first_fold_failed([{'EXIT', {fold_failed, Ref}} | _]) when is_map(Ref) ->
    {ok, Ref};
first_fold_failed([{'EXIT', {{fold_failed, Ref}, _Stack}} | _]) when is_map(Ref) ->
    {ok, Ref};
first_fold_failed([_ | Rest]) ->
    first_fold_failed(Rest);
first_fold_failed([]) ->
    none.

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

%% Lease append. Not notified. User handlers drop these types. The
%% next boot replays them.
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
            Open = open_in_order(directory(State1)),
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

release_all([], State) ->
    State;
release_all([Id | Rest], State) ->
    release_all(Rest, release_one(State, Id)).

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
    Child = maps:get(Id, directory(State), #{}),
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
    case maps:get(status, maps:get(Id, directory(State), #{}), open) of
        quarantined ->
            State;
        _ ->
            append_directory(State, <<"child_quarantined">>, Id)
    end.

note_released(State, Id) ->
    case maps:get(status, maps:get(Id, directory(State), #{}), open) of
        quarantined ->
            append_directory(State, <<"child_released">>, Id);
        _ ->
            State
    end.

note_child_closed(State, Id) ->
    case maps:get(status, maps:get(Id, directory(State), #{}), open) of
        closed ->
            State;
        _ ->
            append_directory(State, <<"child_closed">>, Id)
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

%% Directory append. Same type and body as before. Not notified to
%% user handlers. After the append commits, re-read that message and
%% apply it through the directory handler. The fold is the rule. Do
%% not set status in a shell map. An append error does not stop. A
%% failed apply after a commit does: callers, including `release/1`,
%% return a map, so this is an exit. A failed child start does not
%% come through here.
append_directory(State, Type, ChildId) ->
    case append_directory_at(refresh_expected(State), Type, ChildId) of
        {ok, State1} ->
            State1;
        {stop, Reason} ->
            exit(Reason);
        {error, wrong_expected_version} ->
            case append_directory_at(refresh_expected(State), Type, ChildId) of
                {ok, State1} ->
                    State1;
                {stop, Reason} ->
                    exit(Reason);
                _ ->
                    lost(State),
                    State
            end;
        {error, _} ->
            State
    end.

append_directory_at(State, Type, ChildId) ->
    case sql_stream_store_actors_io:append(
        maps:get(store, State),
        maps:get(id, State),
        maps:get(expected, State),
        Type,
        #{<<"id_original">> => ChildId}
    ) of
        {ok, #append_result{current_version = Version}} ->
            applied_version(State, Version);
        {error, _} ->
            case sql_stream_store_actors_io:append_any(
                maps:get(store, State),
                maps:get(id, State),
                Type,
                #{<<"id_original">> => ChildId}
            ) of
                {ok, #append_result{current_version = Version}} ->
                    applied_version(State, Version);
                {error, _} = Error ->
                    Error
            end
    end.

%% Re-read the committed message. `open_message_id`, version, and
%% position come from that message. Do not notify. Do not include
%% lease types or user types in this batch.
apply_committed(State, Version) when is_integer(Version) ->
    case read_committed(State, Version) of
        {ok, Message} ->
            apply_directory(State, [Message]);
        {error, _} = Error ->
            Error
    end.

read_committed(State, Version) ->
    case sql_stream_store_actors_io:read_forwards(
        maps:get(store, State), maps:get(id, State), Version
    ) of
        {ok, Messages, _} ->
            case [M || #stream_message{stream_version = V} = M <- Messages, V =:= Version] of
                [Message] ->
                    {ok, Message};
                _ ->
                    {error, notify_failed}
            end;
        {error, _} = Error ->
            Error
    end.

applied_version(State, Version) ->
    case apply_committed(State, Version) of
        {ok, _Directory} ->
            {ok, State#{expected => Version}};
        {error, {fold_failed, Ref}} ->
            {stop, {fold_failed, Ref}};
        {error, Reason} ->
            {stop, Reason}
    end.

%% Explicit apply. Notify is a no-op on the directory handler, so the
%% version-0 domain batch does not move it.
apply_directory(#{manager := Manager}, Messages) when is_pid(Manager), is_list(Messages) ->
    Id = sql_stream_store_actors_directory:handler_id(),
    try gen_event:call(Manager, Id, {apply, Messages}, infinity) of
        {ok, Directory} when is_map(Directory) ->
            {ok, Directory};
        {error, {fold_failed, Ref}} when is_map(Ref) ->
            {error, {fold_failed, Ref}};
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, Other}
    catch
        _:Reason ->
            {error, Reason}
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

%% Callback type, not `<<"state">>`. Empty already returned. Reserved
%% already returned. Notify only after the append commits. A raise
%% does not write poison here.
append_user(State, Events) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_io:append_many(Store, Id, maps:get(expected, State), Events) of
        {ok, #append_result{current_version = Version}} ->
            State1 = State#{expected => Version},
            case notify_committed(State1, length(Events), Version) of
                ok ->
                    {ok, State1};
                {fold_failed, Ref} ->
                    {stop, {fold_failed, Ref}, State1};
                {handler_exit, Reason} ->
                    {stop, Reason, State1};
                {error, Reason} ->
                    {stop, Reason, State1}
            end;
        {error, wrong_expected_version} ->
            lost(State),
            {stop, normal, {error, wrong_expected_version}, State};
        {error, _} = Error ->
            Error
    end.

%% Re-read so the wrapper has the real message id and position.
notify_committed(State, Count, Version) ->
    First = Version - Count + 1,
    case sql_stream_store_actors_io:read_forwards(maps:get(store, State), maps:get(id, State), First) of
        {ok, Messages, _} ->
            Batch = [Message || #stream_message{stream_version = V} = Message <- Messages,
                                V >= First, V =< Version],
            case length(Batch) of
                Count ->
                    notify(State, Batch);
                _ ->
                    {error, notify_failed}
            end;
        {error, _} = Error ->
            Error
    end.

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
    case maps:get(ChildId, directory(State), undefined) of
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
        {ok, #append_result{current_version = Version} = Result} ->
            State1 = State#{expected => Version},
            ok = insert_cursor_once(State1, Result),
            case apply_committed(State1, Version) of
                {ok, _Directory} ->
                    open_started(State1, ChildId, Module, Args);
                {error, {fold_failed, Ref}} ->
                    {stop, {fold_failed, Ref}, State1};
                {error, Reason} ->
                    {stop, Reason, State1}
            end
    end.

%% The fold recorded the child, including `open_message_id`.
open_started(State, ChildId, Module, Args) ->
    Child = maps:get(ChildId, directory(State), #{module => Module, args => Args}),
    State1 = ensure_tree(State),
    _ = continue_closed_stream(maps:get(store, State1), ChildId),
    case outcome(start_child(State1, ChildId, Child, false)) of
        {ok, _Pid} ->
            {reply, ok, State1};
        {running, _Pid} ->
            {reply, ok, State1};
        closed ->
            {reply, {error, closed}, note_child_closed(State1, ChildId)};
        shredded ->
            {reply, {error, shredded}, note_child_closed(State1, ChildId)};
        {failed, Kind, Ref} ->
            {reply, {error, Kind}, quarantine_failed(State1, ChildId, Kind, Ref)}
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
            case maps:get(status, maps:get(ChildId, directory(State), #{}), open) of
                closed ->
                    {ok, State};
                _ ->
                    case append_directory(State#{expected => Expected}, <<"child_closed">>, ChildId) of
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
%% child's fold still includes the old events.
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
    Ids = [Id || {Id, #{status := Status}} <- maps:to_list(directory(State)), Status =/= closed],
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

open_in_order(Directory) ->
    Open = [{Id, Child} || {Id, #{status := open} = Child} <- maps:to_list(Directory)],
    lists:sort(fun({_, A}, {_, B}) ->
        maps:get(open_version, A, 0) =< maps:get(open_version, B, 0)
    end, Open).

quarantined_ids(Directory) ->
    [Id || {Id, #{status := quarantined}} <- maps:to_list(Directory)].

stop_manager(#{manager := Manager}) when is_pid(Manager) ->
    try unlink(Manager) catch _:_ -> ok end,
    try gen_event:stop(Manager) catch _:_ -> ok end,
    ok;
stop_manager(_) ->
    ok.

exit_reason({fold_failed, Ref}) when is_map(Ref) ->
    {fold_failed, Ref};
exit_reason({'EXIT', {fold_failed, Ref}}) when is_map(Ref) ->
    {fold_failed, Ref};
exit_reason({'EXIT', {{fold_failed, Ref}, _Stack}}) when is_map(Ref) ->
    {fold_failed, Ref};
exit_reason(Reason) ->
    Reason.

kind_of(sql_stream_store_actors_supervisor) ->
    supervisor;
kind_of(_) ->
    edge.

unique_shells(Module) ->
    lists:usort([Name || Name <- behaviour_names(Module), is_shell(Name)]).

behaviour_names(Module) ->
    Attrs = Module:module_info(attributes),
    lists:flatten([attr(behaviour, Attrs), attr(behavior, Attrs)]).

attr(Name, [{Name, Values} | _]) when is_list(Values) ->
    Values;
attr(Name, [_ | Rest]) ->
    attr(Name, Rest);
attr(_, []) ->
    [].

is_shell(sql_stream_store_actors_gen_server) ->
    true;
is_shell(sql_stream_store_actors_gen_statem) ->
    true;
is_shell(sql_stream_store_actors_supervisor) ->
    true;
is_shell(_) ->
    false.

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

lease_types() ->
    [<<"claimed">>, <<"taken_over">>, <<"renewed">>, <<"closed">>].

directory_types() ->
    [<<"child_opened">>, <<"child_closed">>, <<"child_quarantined">>, <<"child_released">>].

user_drop(supervisor) ->
    lease_types() ++ directory_types();
user_drop(_) ->
    lease_types().

reserved(supervisor, Type) ->
    lists:member(Type, lease_types()) orelse lists:member(Type, directory_types());
reserved(_, Type) ->
    lists:member(Type, lease_types()).

claim_body() ->
    #{<<"node">> => atom_to_binary(node(), utf8)}.

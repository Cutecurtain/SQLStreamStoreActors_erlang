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
%% `on_handler_exit/2` is that stop. The shell does not renew. An idle
%% owner writes nothing.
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
    on_handler_exit/2,
    terminate/1,
    close_stream/2,
    claim/3,
    child_spec/2,
    callback_shell/1,
    code_change/3,
    finish_code_change/1,
    library_extra/0,
    library_upgrade/1,
    open_child_start/1,
    has_call/1,
    with_domain/1,
    drop_legacy_domain_table/0,
    format_status/1,
    format_status/2,
    format_handler_status/1,
    format_handler_status/2
]).

-define(LEASE_MS, 60000).
-define(BEHAVIOUR_HANDLER, {sql_stream_store_actors_handler, behaviour}).

-spec boot(map()) -> {ok, map()} | {stop, term()}.
boot(Opts) when is_map(Opts) ->
    prepare(Opts).

-spec release(map()) -> map().
release(State) ->
    Ids = maps:get(release_ids, State, []),
    State1 = release_all(Ids, State),
    State1#{release_ids => []}.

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

%% `gen_event:call` returns `{error, bad_module}` when the handler is
%% missing, and `{error, {'EXIT', Reason}}` when it crashed. Those
%% tuples are not the domain. The crash reason can contain domain or
%% payload, so the error uses only a class atom.
%%
%% From 1.2.4 the handler wraps a live domain as `{domain, Domain}`.
%% An older handler returns the bare domain, which may itself be
%% `{domain, _}`. `wraps_domain/0` is the difference.
-spec handler_state(map()) -> term().
handler_state(#{manager := Manager}) when is_pid(Manager) ->
    case gen_event:call(Manager, ?BEHAVIOUR_HANDLER, state, infinity) of
        {domain, Domain} ->
            case handler_wraps_domain() of
                true ->
                    Domain;
                false ->
                    {domain, Domain}
            end;
        {error, bad_module} ->
            error({handler_state, bad_module});
        {error, {'EXIT', _Reason}} ->
            error({handler_state, handler_exit});
        {error, _Reason} ->
            error({handler_state, handler_error});
        Domain ->
            Domain
    end.

%% 1.2.5 exports `wraps_domain/0`. 1.2.4 wraps but does not export it;
%% that beam contains the atom `domain`. Older handlers do not.
handler_wraps_domain() ->
    Mod = sql_stream_store_actors_handler,
    _ = code:ensure_loaded(Mod),
    case erlang:function_exported(Mod, wraps_domain, 0) of
        true ->
            true;
        false ->
            handler_beam_has_domain(Mod)
    end.

handler_beam_has_domain(Mod) ->
    case code:which(Mod) of
        Path when is_list(Path) ->
            case beam_lib:chunks(Path, [atoms]) of
                {ok, {Mod, [{atoms, Atoms}]}} ->
                    lists:keymember(domain, 2, Atoms);
                _ ->
                    false
            end;
        _ ->
            false
    end.

%% Domain lives in the handler. Copy it into the shell state so
%% `format_status` can read it after `terminate/1` stops the manager.
%% The copy stays in this process. It is not a named table.
%%
%% Callers refresh this copy after `append_facts/2` has already saved
%% the events. A failed read at that point must not crash the reply:
%% the caller would believe the append failed. Keep the last copy.
%% The handler EXIT stops the shell. On boot there is no last copy,
%% so a failed read still crashes.
-spec with_domain(map()) -> map().
with_domain(State) ->
    try handler_state(State) of
        Domain ->
            State#{domain => Domain}
    catch
        Class:Reason:Stack ->
            case maps:is_key(domain, State) of
                true ->
                    State;
                false ->
                    erlang:raise(Class, Reason, Stack)
            end
    end.

%% 1.2.1 kept domain copies in this public table. A relup from that
%% unpublished release must drop the table if it is still present.
%% `ets:delete` raises `badarg` if the table vanished between the
%% check and the delete, or if another process owns it. Cleanup is
%% best-effort and must not fail boot or `code_change`. Log the
%% failure class only. Do not log table contents.
-spec drop_legacy_domain_table() -> ok.
drop_legacy_domain_table() ->
    try
        case ets:info(sql_stream_store_actors_domain) of
            undefined ->
                ok;
            _ ->
                ets:delete(sql_stream_store_actors_domain),
                ok
        end
    catch
        Class:_Reason ->
            warn_legacy_drop(Class)
    end,
    case ets:info(sql_stream_store_actors_domain) of
        undefined ->
            ok;
        _ ->
            warn_legacy_drop(still_present)
    end.

warn_legacy_drop(Class) ->
    logger:warning(
        "sql_stream_store_actors: could not delete leftover table "
        "sql_stream_store_actors_domain (~p)",
        [Class]
    ),
    ok.

%% OTP 25+ calls `format_status/1` with a map. The shell state is the
%% runtime map. The user module sees its own domain as `state`.
-spec format_status(map()) -> map().
format_status(Status) when is_map(Status) ->
    format_status(status_opt(Status), Status).

%% Legacy `format_status/2`. `Opt` is `normal` or `terminate`.
%% `Status` is the OTP map, or `[PDict, State]`.
-spec format_status(normal | terminate, map() | list()) -> map() | term().
format_status(Opt, Status) when is_map(Status) ->
    try
        format_shell_status(Opt, Status)
    catch
        _:_ ->
            redact_status(Status)
    end;
format_status(Opt, [_PDict, State, Data]) ->
    Formatted = format_status(Opt, #{state => State, data => Data}),
    {maps:get(state, Formatted, State), maps:get(data, Formatted, redacted)};
format_status(Opt, [_PDict, State]) ->
    format_status(Opt, [State]);
format_status(Opt, [State]) ->
    Formatted = format_status(Opt, #{state => State}),
    maps:get(state, Formatted, redacted);
format_status(_Opt, _Status) ->
    redacted.

%% The handler map holds the domain. OTP calls this module, not the
%% user module. Delegate, or hide the domain.
-spec format_handler_status(map()) -> map().
format_handler_status(Status) when is_map(Status) ->
    format_handler_status(status_opt(Status), Status).

-spec format_handler_status(normal | terminate, map() | list()) -> map() | term().
format_handler_status(Opt, Status) when is_map(Status) ->
    try
        format_handler_status_map(Opt, Status)
    catch
        _:_ ->
            redact_status(Status)
    end;
format_handler_status(Opt, [_PDict, State]) ->
    format_handler_status(Opt, [State]);
format_handler_status(Opt, [State]) ->
    Formatted = format_handler_status(Opt, #{state => State}),
    maps:get(state, Formatted, redacted);
format_handler_status(_Opt, _Status) ->
    redacted.

format_shell_status(Opt, Status) ->
    Shell = shell_map(Status),
    Domain = domain_for_status(Shell),
    UserStatus = user_status_map(Status, Domain),
    Module = shell_module(Shell),
    Formatted = delegate_status(Module, Opt, UserStatus),
    keep_keys(Status, Formatted).

%% gen_server keeps the runtime map in `state`. gen_statem keeps the
%% state name in `state` and the runtime map in `data`.
shell_map(#{data := Data}) when is_map(Data) ->
    Data;
shell_map(#{state := State}) when is_map(State) ->
    State;
shell_map(_) ->
    #{}.

format_handler_status_map(Opt, Status) ->
    Handler = maps:get(state, Status, #{}),
    Domain = handler_domain(Handler),
    Module = handler_module(Handler),
    UserStatus = Status#{state => Domain},
    Formatted = delegate_status(Module, Opt, UserStatus),
    keep_keys(Status, Formatted).

user_status_map(Status, Domain) ->
    case maps:is_key(data, Status) of
        true ->
            Status#{data => Domain};
        false ->
            Status#{state => Domain}
    end.

delegate_status(Module, Opt, Status) when is_atom(Module) ->
    case exported_status(Module, format_status, 1) of
        true ->
            user_format_status_1(Module, Status);
        false ->
            case exported_status(Module, format_status, 2) of
                true ->
                    user_format_status_2(Module, Opt, Status);
                false ->
                    redact_status(Status)
            end
    end;
delegate_status(_Module, _Opt, Status) ->
    redact_status(Status).

user_format_status_1(Module, Status) ->
    try Module:format_status(Status) of
        NewStatus when is_map(NewStatus) ->
            keep_keys(Status, NewStatus);
        Other ->
            Status#{state => Other}
    catch
        _:_ ->
            redact_status(Status)
    end.

user_format_status_2(Module, Opt, Status) ->
    Domain = user_domain(Status),
    try Module:format_status(Opt, [get(), Domain]) of
        Result ->
            put_user_domain(Status, Result)
    catch
        _:_ ->
            redact_status(Status)
    end.

user_domain(Status) ->
    case maps:is_key(data, Status) of
        true ->
            maps:get(data, Status, redacted);
        false ->
            maps:get(state, Status, redacted)
    end.

put_user_domain(Status, Result) ->
    case maps:is_key(data, Status) of
        true ->
            Status#{data => Result};
        false ->
            Status#{state => Result}
    end.

keep_keys(Original, New) when is_map(Original), is_map(New) ->
    case lists:sort(maps:keys(Original)) =:= lists:sort(maps:keys(New)) of
        true ->
            New;
        false ->
            redact_status(Original)
    end;
keep_keys(Original, _New) ->
    redact_status(Original).

%% Hide the runtime map, the domain, and the last message. Keep
%% `reason`. A crash report still names why the process stopped.
redact_status(Status) when is_map(Status) ->
    maps:map(fun redact_status_field/2, Status);
redact_status(_Status) ->
    redacted.

redact_status_field(state, State) ->
    public_state(State);
redact_status_field(data, _Data) ->
    redacted;
redact_status_field(message, _Message) ->
    redacted;
redact_status_field(log, Log) ->
    redact_log(Log);
redact_status_field(_Key, Value) ->
    Value.

public_state(#{module := Module, id := Id}) ->
    #{module => Module, id => Id};
public_state(#{module := Module, state := _Domain}) ->
    #{module => Module, state => redacted};
public_state(_State) ->
    redacted.

redact_log(Log) when is_list(Log) ->
    [redact_log_event(Event) || Event <- Log];
redact_log(_Log) ->
    redacted.

redact_log_event({in, _Msg}) ->
    {in, redacted};
redact_log_event({in, _Msg, _From}) ->
    {in, redacted};
redact_log_event({out, _Msg, From, _State}) ->
    {out, redacted, From, redacted};
redact_log_event({noreply, _State}) ->
    {noreply, redacted};
redact_log_event(_Event) ->
    redacted.

%% Read the copy kept in the shell state. Do not call the handler
%% here: `terminate/1` has already stopped it, and a suspended
%% handler does not answer `gen_event:call`.
domain_for_status(#{domain := Domain}) ->
    Domain;
domain_for_status(_Shell) ->
    redacted.

shell_module(#{module := Module}) when is_atom(Module) ->
    Module;
shell_module(_) ->
    undefined.

handler_module(#{module := Module}) when is_atom(Module) ->
    Module;
handler_module(_) ->
    undefined.

handler_domain(#{state := Domain}) ->
    Domain;
handler_domain(_) ->
    redacted.

status_opt(Status) ->
    case maps:is_key(reason, Status) of
        true ->
            terminate;
        false ->
            normal
    end.

exported_status(Module, Fun, Arity) ->
    code:ensure_loaded(Module),
    erlang:function_exported(Module, Fun, Arity).

-spec version(map()) -> integer().
version(State) ->
    maps:get(expected, State).

%% Only read. A handler owns the map when one is installed. A
%% supervisor with no shell keeps the same fold in `directory`. No
%% second set of rules.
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
directory(#{directory := Directory}) when is_map(Directory) ->
    Directory;
directory(_) ->
    #{}.

-spec which_children(map()) -> [{term(), pid() | undefined, worker | supervisor, [module()]}].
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

-spec on_handler_exit(term(), map()) -> {stop, term(), map()}.
on_handler_exit(Reason, State) ->
    {stop, exit_reason(Reason), State}.

-spec terminate(map()) -> ok.
terminate(State) ->
    stop_tree(State),
    unregister_name(State),
    unregister_running(State),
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
    Module = maps:get(module, Opts, undefined),
    case callback_shell(Module) of
        {ok, sql_stream_store_actors_supervisor} ->
            child_spec(Id, Opts, supervisor_modules(Module), supervisor, infinity);
        {ok, Shell} ->
            child_spec(Id, Opts, shell_modules(Shell, Module), worker, 5000);
        {error, start_failed} ->
            child_spec(Id, Opts, [sql_stream_store_actors], worker, 5000)
    end.

%% Tree so a patch of that module suspends the front. The user module
%% so the user's appup finds this process. The shell stays in the list.
supervisor_modules(Module) when is_atom(Module) ->
    [sql_stream_store_actors_tree, sql_stream_store_actors_supervisor, Module];
supervisor_modules(_) ->
    [sql_stream_store_actors_tree, sql_stream_store_actors_supervisor].

shell_modules(Shell, Module) when is_atom(Module) ->
    [Shell, Module];
shell_modules(Shell, _) ->
    [Shell].

child_spec(Id, Opts, Modules, Type, Shutdown) ->
    #{
        id => Id,
        start => {sql_stream_store_actors_runtime, open_child_start, [Opts]},
        restart => maps:get(restart, Opts, transient),
        shutdown => Shutdown,
        type => Type,
        modules => Modules
    }.

%% Patch appup Extra. Not a user `code_change` argument.
-spec library_extra() -> {sql_stream_store_actors, upgrade}.
library_extra() ->
    {sql_stream_store_actors, upgrade}.

-spec library_upgrade(term()) -> boolean().
library_upgrade({sql_stream_store_actors, upgrade}) ->
    true;
library_upgrade(_) ->
    false.

%% Facts from user handlers, then the same append as a command.
%% An empty list writes nothing. A handler error writes nothing.
%% The directory handler is not a user callback. A library Extra
%% does not reach this function.
-spec code_change(map(), term(), term()) ->
    {ok, map()} | {error, term()} | {stop, term(), map()} | {stop, normal, term(), map()}.
code_change(#{manager := Manager} = State, OldVsn, Extra) when is_pid(Manager) ->
    State1 = ensure_page_size(State),
    Ids = user_handler_ids(gen_event:which_handlers(Manager)),
    case change_handlers(Manager, Ids, OldVsn, Extra, []) of
        {ok, []} ->
            {ok, State1};
        {ok, Events} ->
            case event_list(Events) of
                true ->
                    append_facts(State1, Events);
                false ->
                    {error, bad_return}
            end;
        {error, Reason} ->
            {error, Reason}
    end;
code_change(State, _OldVsn, _Extra) ->
    {ok, ensure_page_size(State)}.

%% A process started before 1.3.0 has no `page_size`. The old read
%% used 256. Keep that until the process stops.
ensure_page_size(State) ->
    State#{page_size => page_size_of(State)}.

page_size_of(State) ->
    case maps:find(page_size, State) of
        {ok, Page} when is_integer(Page), Page >= 1, Page =< 10000 ->
            Page;
        _ ->
            256
    end.

%% `code_change` cannot stop the process. The message runs after resume.
-spec finish_code_change(
    {ok, map()} | {error, term()} | {stop, term(), map()} | {stop, normal, term(), map()}
) ->
    {ok, map()} | {error, term()}.
finish_code_change({ok, State}) ->
    {ok, State};
finish_code_change({error, Reason}) ->
    {error, Reason};
finish_code_change({stop, normal, {error, wrong_expected_version}, _State}) ->
    self() ! {sql_stream_store_actors, stop, normal},
    {error, wrong_expected_version};
finish_code_change({stop, Reason, _State}) ->
    self() ! {sql_stream_store_actors, stop, Reason},
    {error, Reason}.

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

change_handlers(_Manager, [], _OldVsn, _Extra, Acc) ->
    {ok, lists:append(lists:reverse(Acc))};
change_handlers(Manager, [Id | Rest], OldVsn, Extra, Acc) ->
    case gen_event:call(Manager, Id, {code_change, OldVsn, Extra}, infinity) of
        {ok, Events} when is_list(Events) ->
            change_handlers(Manager, Rest, OldVsn, Extra, [Events | Acc]);
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, Other}
    end.

event_list([]) ->
    true;
event_list([{Type, _Body} | Rest]) when is_binary(Type) ->
    event_list(Rest);
event_list(_) ->
    false.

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
    case sql_stream_store_actors_io:page_size(Opts) of
        {error, Reason} ->
            {stop, Reason};
        {ok, Page} ->
            prepare_id(Opts#{page_size => Page})
    end.

prepare_id(Opts) ->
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
        reopen => maps:get(reopen, Opts, false),
        challenge => maps:get(challenge, Opts, false),
        observed_at => maps:get(observed_at, Opts, undefined),
        kind => edge,
        expected => ?EXPECTED_VERSION_NO_STREAM,
        tree => maps:get(tree, Opts, undefined),
        supervisor => maps:get(supervisor, Opts, undefined),
        pure => maps:get(pure, Opts, false),
        sup_flags => maps:get(sup_flags, Opts, undefined),
        static_children => maps:get(static_children, Opts, []),
        directory => #{},
        registered => false,
        release_ids => [],
        manager => undefined,
        drop => lease_types(),
        page_size => maps:get(page_size, Opts)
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
continue_closed(#{pure := true} = State, {ok, {message, #stream_message{stream_version = Version}}}) ->
    case fold_pure(State#{expected => Version}) of
        {ok, State1} ->
            seeded_finish(State1);
        {stop, _} = Stop ->
            Stop
    end;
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

boot_fresh(#{pure := true} = State) ->
    seeded_finish(State#{directory => #{}, release_ids => []});
boot_fresh(State) ->
    case install_handlers(State) of
        {stop, _} = Stop ->
            Stop;
        {ok, State1} ->
            finish(State1#{release_ids => []})
    end.

boot_events(#{pure := true} = State) ->
    case fold_pure(State) of
        {ok, State1} ->
            seeded_finish(State1);
        {stop, _} = Stop ->
            Stop
    end;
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
    case behaviour_seed(State) of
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

%% Supervisor `init/1` already ran in the registered process. It
%% returned flags and children, not a domain. The shell seed is the
%% start args. Do not call it again.
behaviour_seed(#{sup_flags := Flags, args := Args}) when is_map(Flags) ->
    {ok, Args};
behaviour_seed(State) ->
    call_init(maps:get(module, State), maps:get(args, State), maps:get(behaviour, State)).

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
    case replay_pages(State, ?STREAM_VERSION_START, check) of
        {error, shredded} ->
            {stop, shredded};
        {ok, State1} ->
            {ok, State1#{release_ids => []}};
        {stop, _} = Stop ->
            Stop;
        {error, Reason} ->
            {stop, Reason}
    end.

fold_supervisor(State, _Reopen) ->
    case directory_fold(State) of
        {error, Reason} ->
            {stop, Reason};
        {ok, Directory, Tip, HadRow} ->
            %% The handler is the applier. Do not store a shell map.
            %% Do not apply the version-0 domain batch here.
            ok = write_bound(State, HadRow, Directory, Tip),
            case fold_own_state(State) of
                {ok, State2} ->
                    Release = quarantined_ids(Directory),
                    {ok, State2#{release_ids => Release}};
                {stop, _} = Stop ->
                    Stop
            end
    end.

directory_fold(State) ->
    Cursor = maps:get(cursor, State),
    Id = maps:get(id, State),
    case sql_stream_store_actors_cursor:read_cursor(Cursor, Id) of
        {error, _} = Error ->
            Error;
        {ok, none} ->
            fold_directory_from(State, ?STREAM_VERSION_START, none);
        {ok, {Version, _Pos} = Bound} ->
            case cursor_lies(State, Version) of
                {error, _} = Error ->
                    Error;
                true ->
                    fold_directory_from(State, ?STREAM_VERSION_START, none);
                false ->
                    fold_directory_from(State, Version, Bound)
            end
    end.

cursor_lies(State, Version) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    Page = page_size_of(State),
    case sql_stream_store_actors_io:first_forwards(Store, Id, Version, Page) of
        {ok, #stream_message{stream_version = Seen}} when Seen < Version ->
            true;
        {ok, _} ->
            false;
        {error, _} = Error ->
            Error
    end.

fold_directory_from(State, From, HadRow) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    Page = page_size_of(State),
    case sql_stream_store_actors_io:fold_forwards(
        Store, Id, From, Page, fun(Ms, Directory) -> apply_directory_page(State, Ms, Directory) end, #{}
    ) of
        {ok, Directory, Tip} ->
            {ok, Directory, Tip, HadRow};
        {error, {fold_failed, Ref}} ->
            case write_poison(State, Id, <<"fold_failed">>, Ref) of
                {ok, _} ->
                    {error, {fold_failed, Ref}};
                Other ->
                    {error, {poison_failed, Other}}
            end;
        {error, _} = Error ->
            Error
    end.

%% A shell keeps the directory in the handler. A pure supervisor
%% threads the map, because it has no handler.
apply_directory_page(#{manager := Manager} = State, Messages, _Directory) when is_pid(Manager) ->
    apply_directory(State, Messages);
apply_directory_page(_State, Messages, Directory) ->
    sql_stream_store_actors_fold:directory(Messages, Directory).

%% Domain read is a separate forward read from version 0. Skip it
%% when `handle_event/2` is missing and there are no extra handlers,
%% so actors_pure does not do the version-0 read. Extras are replayed
%% on this read, so they still need it.
fold_own_state(State) ->
    case domain_read(State) of
        false ->
            {ok, State};
        true ->
            case replay_pages(State, ?STREAM_VERSION_START, ignore) of
                {error, shredded} ->
                    {stop, shredded};
                {ok, State1} ->
                    {ok, State1};
                {stop, _} = Stop ->
                    Stop;
                {error, Reason} ->
                    {stop, Reason}
            end
    end.

%% One page at a time. The page is applied, then dropped.
replay_pages(State, From, Poison) ->
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    Page = page_size_of(State),
    case sql_stream_store_actors_io:fold_forwards(
        Store,
        Id,
        From,
        Page,
        fun(Ms, _) ->
            case replay(State, Ms, Poison) of
                {ok, _} ->
                    {ok, ok};
                {stop, Reason} ->
                    {error, {stop, Reason}}
            end
        end,
        ok
    ) of
        {ok, _, _} ->
            {ok, State};
        {error, {stop, Reason}} ->
            {stop, Reason};
        {error, _} = Error ->
            Error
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
                            case start_open(State1) of
                                {ok, Opened} ->
                                    %% This process keeps running. A pure
                                    %% boot is the tree pid; that init
                                    %% overwrites this registration.
                                    register_running(Opened),
                                    {ok, Opened};
                                Stop ->
                                    Stop
                            end;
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
    case sql_stream_store_actors_io:latest_claim(Store, Id, page_size_of(State)) of
        {error, _} = Error ->
            Error;
        {ok, none} ->
            append_type(State, <<"claimed">>);
        {ok, #stream_message{}} ->
            append_type(State, <<"taken_over">>)
    end.

%% Ownership append. Not notified. User handlers drop these types.
%% The next boot replays them and drops them again. An idle owner
%% does not append.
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
%% The supervisor process already exists. Do not start another tree,
%% and do not fold or claim here. That already happened above.
start_open(#{tree := Tree} = State) when is_pid(Tree) ->
    Open = open_in_order(directory(State)),
    State1 = lists:foldl(fun({Id, Child}, Acc) -> start_open_one(Acc, Id, Child) end, State, Open),
    open_static(State1);
start_open(_State) ->
    {stop, {start_failed, #{kind => <<"start_failed">>}}}.

%% Init children the directory does not already have open. A closed
%% static child is opened again: a supervisor restart starts its init
%% list. A quarantined one stays with release. An already open one
%% was started above and is not appended again.
open_static(State) ->
    open_static(maps:get(static_children, State, []), State).

open_static([], State) ->
    {ok, State};
open_static([Spec | Rest], State) ->
    case ensure_static(State, Spec) of
        {ok, State1} ->
            open_static(Rest, State1);
        {stop, Reason} ->
            {stop, Reason}
    end.

ensure_static(State, #{id := Id, module := Module, args := Args}) ->
    case maps:get(status, maps:get(Id, directory(State), #{}), missing) of
        open ->
            {ok, State};
        quarantined ->
            {ok, State};
        _ ->
            static_open(State, Id, Module, Args)
    end.

static_open(State, Id, Module, Args) ->
    case open_child(State, Id, Module, Args) of
        {reply, ok, State1} ->
            {ok, State1};
        {reply, {error, _}, State1} ->
            {ok, State1};
        {stop, Reason, _Reply, _State} ->
            {stop, Reason};
        {stop, Reason, _State} ->
            {stop, Reason}
    end.

restart_of(State, Id) ->
    case static_spec(maps:get(static_children, State, []), Id) of
        #{restart := Restart} ->
            Restart;
        _ ->
            transient
    end.

static_spec([], _Id) ->
    undefined;
static_spec([#{id := Id} = Spec | _], Id) ->
    Spec;
static_spec([_ | Rest], Id) ->
    static_spec(Rest, Id).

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
                        page_size => page_size_of(State),
                        reopen => Reopen,
                        restart => restart_of(State, Id)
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

%% Shutdown, then delete, then the fact. `transient` does not restart
%% `shutdown`. A kill would. A missing spec is not an error.
quarantine_failed(State, Id, Kind, Ref) ->
    case Kind of
        <<"fold_failed">> ->
            ok;
        _ ->
            write_poison(State, Id, Kind, Ref)
    end,
    stop_otp_child(State, Id),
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
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    Page = page_size_of(State),
    case sql_stream_store_actors_io:fold_forwards(
        Store,
        Id,
        Version,
        Page,
        fun(Ms, Found) ->
            case Found of
                undefined ->
                    case [M || #stream_message{stream_version = V} = M <- Ms, V =:= Version] of
                        [Message] ->
                            {halt, Message};
                        [] ->
                            {ok, undefined};
                        _ ->
                            {error, notify_failed}
                    end;
                _ ->
                    {ok, Found}
            end
        end,
        undefined
    ) of
        {ok, #stream_message{} = Message, _} ->
            {ok, Message};
        {ok, _, _} ->
            {error, notify_failed};
        {error, _} = Error ->
            Error
    end.

applied_version(State, Version) ->
    case apply_committed(State, Version) of
        {ok, Directory} ->
            {ok, store_directory(State#{expected => Version}, Directory)};
        {error, {fold_failed, Ref}} ->
            {stop, {fold_failed, Ref}};
        {error, Reason} ->
            {stop, Reason}
    end.

%% The handler owns the map. A pure supervisor stores the fold.
store_directory(#{manager := Manager} = State, _Directory) when is_pid(Manager) ->
    State;
store_directory(State, Directory) when is_map(Directory) ->
    State#{directory => Directory};
store_directory(State, _Directory) ->
    State.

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
    end;
apply_directory(State, Messages) when is_list(Messages) ->
    sql_stream_store_actors_fold:directory(Messages, maps:get(directory, State, #{})).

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
    Store = maps:get(store, State),
    Id = maps:get(id, State),
    Page = page_size_of(State),
    case sql_stream_store_actors_io:fold_forwards(
        Store,
        Id,
        First,
        Page,
        fun(Ms, Acc) ->
            Keep = [Message || #stream_message{stream_version = V} = Message <- Ms,
                               V >= First, V =< Version],
            %% Pages arrive forward. Append this page after the pages
            %% already kept, so the batch stays in stream order.
            Acc1 = Acc ++ Keep,
            case lists:any(fun(#stream_message{stream_version = V}) -> V >= Version end, Ms) of
                true ->
                    {halt, Acc1};
                false ->
                    {ok, Acc1}
            end
        end,
        []
    ) of
        {ok, Batch, _} ->
            case length(Batch) of
                Count ->
                    notify(State, Batch);
                _ ->
                    {error, notify_failed}
            end;
        {error, _} = Error ->
            Error
    end.

%% The start function appends. This process does not. A bad id and an
%% already open child come back from that function and write nothing.
handle_open(ChildId, Module, Args, State) ->
    case maps:get(kind, State) of
        edge ->
            {reply, {error, not_a_supervisor}, State};
        supervisor ->
            open_armed(State, ChildId, Module, Args)
    end.

already_open_directory(Directory, ChildId) ->
    case maps:get(ChildId, Directory, undefined) of
        #{status := open} ->
            true;
        #{status := quarantined} ->
            true;
        _ ->
            false
    end.

%% Holds the supervisor only as the caller of `start_child`. The append
%% runs in the child's start function, on the inner tree. It does not
%% call this process back.
open_armed(State, ChildId, Module, Args) ->
    State0 = refresh_expected(State),
    Parent = self(),
    arm_open(Parent, ChildId, #{
        directory => directory(State0),
        expected => maps:get(expected, State0)
    }),
    State1 = ensure_tree(State0),
    Opts = open_opts(State1, ChildId, Module, Args),
    Result = unwrap_start(supervisor:start_child(maps:get(tree, State1), child_spec(ChildId, Opts))),
    %% The start function was not called. The spec is already in the
    %% tree, so this is `already_open` and writes nothing.
    Left = open_pending(Parent, ChildId),
    clear_open(Parent, ChildId),
    case Left of
        true ->
            stalled_open(State1, Result);
        false ->
            after_open(State1, ChildId, Result)
    end.

open_opts(State, ChildId, Module, Args) ->
    #{
        store => maps:get(store, State),
        cursor => maps:get(cursor, State),
        id => ChildId,
        module => Module,
        args => Args,
        register => global,
        lease_ms => maps:get(lease_ms, State),
        page_size => page_size_of(State),
        reopen => false,
        parent => self(),
        parent_id => maps:get(id, State),
        restart => restart_of(State, ChildId)
    }.

stalled_open(State, {error, {already_started, _Pid}}) ->
    {reply, {error, already_open}, State};
stalled_open(State, {error, already_present}) ->
    {reply, {error, already_open}, State};
stalled_open(State, {error, already_open}) ->
    {reply, {error, already_open}, State};
stalled_open(State, Result) ->
    after_open(State, undefined, Result).

after_open(State, _ChildId, {error, bad_id}) ->
    {reply, {error, bad_id}, State};
after_open(State, _ChildId, {error, already_open}) ->
    {reply, {error, already_open}, State};
after_open(State, _ChildId, {error, wrong_expected_version}) ->
    lost(State),
    {stop, normal, {error, wrong_expected_version}, State};
after_open(State, ChildId, Result) ->
    State1 = refresh_and_apply(State),
    case outcome(Result) of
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

refresh_and_apply(State) ->
    State1 = refresh_expected(State),
    case maps:get(expected, State1) of
        Version when is_integer(Version), Version >= 0 ->
            case apply_committed(State1, Version) of
                {ok, Directory} ->
                    store_directory(State1, Directory);
                _ ->
                    State1
            end;
        _ ->
            State1
    end.

%% `supervisor:start_child/2` wraps a start-function error as
%% `{error, {Reason, Child}}`. `bad_id` and `already_open` must stay
%% those atoms. They wrote nothing.
unwrap_start({error, {bad_id, _Child}}) ->
    {error, bad_id};
unwrap_start({error, {already_open, _Child}}) ->
    {error, already_open};
unwrap_start({error, {wrong_expected_version, _Child}}) ->
    {error, wrong_expected_version};
unwrap_start({error, {closed, _Child}}) ->
    {error, closed};
unwrap_start({error, {shredded, _Child}}) ->
    {error, shredded};
unwrap_start({error, {{start_failed, Ref}, _Child}}) ->
    {error, {start_failed, Ref}};
unwrap_start({error, {{fold_failed, Ref}, _Child}}) ->
    {error, {fold_failed, Ref}};
unwrap_start({error, {{init_failed, Ref}, _Child}}) ->
    {error, {init_failed, Ref}};
unwrap_start({error, {init_failed, _Child}}) ->
    {error, init_failed};
unwrap_start({error, already_present}) ->
    {error, already_open};
unwrap_start({error, {already_started, Pid}}) ->
    {error, {already_started, Pid}};
unwrap_start({error, {{already_started, Pid}, _Child}}) ->
    {error, {already_started, Pid}};
unwrap_start(Other) ->
    Other.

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
            %% `shutdown` does not kill a trapping supervisor.
            exit(Tree, kill),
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

register_name(#{register := none}) ->
    ok;
register_name(#{register := {local, Name}} = State) when is_atom(Name) ->
    try register(Name, name_pid(State)) of
        true ->
            ok
    catch
        error:_ ->
            {already_started, whereis(Name)}
    end;
register_name(#{register := global, id := Id} = State) ->
    case global:whereis_name(Id) of
        Pid when is_pid(Pid) ->
            {already_started, Pid};
        undefined ->
            case global:register_name(Id, name_pid(State)) of
                yes ->
                    ok;
                no ->
                    {already_started, global:whereis_name(Id)}
            end
    end.

%% The registered process is the supervisor when this shell has one.
%% An edge still registers itself.
name_pid(#{supervisor := Sup}) when is_pid(Sup) ->
    Sup;
name_pid(_) ->
    self().

unregister_if(Pid, Pid, Fun) when is_pid(Pid) ->
    Fun(),
    ok;
unregister_if(_, _, _) ->
    ok.

unregister_name(#{registered := true, register := global, id := Id} = State) ->
    unregister_if(global:whereis_name(Id), name_pid(State), fun() ->
        global:unregister_name(Id)
    end);
unregister_name(#{registered := true, register := {local, Name}} = State) when is_atom(Name) ->
    unregister_if(whereis(Name), name_pid(State), fun() ->
        erlang:unregister(Name)
    end);
unregister_name(_) ->
    ok.

%% The process that returned from boot. A supervisor shell is not the
%% public pid, so it does not register the tree. A registry miss must
%% not fail boot or terminate.
register_running(State) ->
    register_pid(self(), running_modules(maps:get(behaviour, State, undefined))),
    register_pid(maps:get(manager, State, undefined), [
        sql_stream_store_actors_handler,
        sql_stream_store_actors_directory
    ]),
    ok.

unregister_running(State) ->
    unregister_pid(self()),
    unregister_pid(maps:get(manager, State, undefined)),
    ok.

running_modules(sql_stream_store_actors_supervisor) ->
    [sql_stream_store_actors_supervisor];
running_modules(Behaviour) when is_atom(Behaviour) ->
    [Behaviour, sql_stream_store_actors];
running_modules(_) ->
    [sql_stream_store_actors].

register_pid(Pid, Modules) when is_pid(Pid) ->
    try sql_stream_store_actors_upgrade:register(Pid, Modules) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end;
register_pid(_, _) ->
    ok.

unregister_pid(Pid) when is_pid(Pid) ->
    try sql_stream_store_actors_upgrade:unregister(Pid) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end;
unregister_pid(_) ->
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

-spec has_call(term()) -> boolean().
has_call(Module) when is_atom(Module) ->
    exported(Module, handle_call, 3);
has_call(_) ->
    false.

%% Claim and the directory fold, for a supervisor with no shell. The
%% same fold function. No version-0 domain read. No handler.
fold_pure(State) ->
    case directory_fold(State) of
        {error, Reason} ->
            {stop, Reason};
        {ok, Directory, Tip, HadRow} ->
            ok = write_bound(State, HadRow, Directory, Tip),
            {ok, State#{
                directory => Directory,
                release_ids => quarantined_ids(Directory)
            }}
    end.

seeded_finish(State) ->
    case seed_user(State) of
        {ok, State1} ->
            finish(State1);
        {stop, _} = Stop ->
            Stop
    end.

%% The seed is not written. A missing `init/1` seeds the args.
%% Same skip as the shell. `init/1` already returned flags.
seed_user(#{sup_flags := Flags, args := Args} = State) when is_map(Flags) ->
    {ok, State#{seed => Args}};
seed_user(State) ->
    Module = maps:get(module, State),
    Args = maps:get(args, State),
    case exported(Module, init, 1) of
        false ->
            {ok, State#{seed => Args}};
        true ->
            try Module:init(Args) of
                {ok, Seed} ->
                    {ok, State#{seed => Seed}};
                {error, _} ->
                    {stop, init_failed};
                _ ->
                    {stop, init_failed}
            catch
                _:_ ->
                    {stop, init_failed}
            end
    end.

%% Child start. Boot and restart have no token, so they only call
%% `start_supervised`. A later `start_child` arms a token. This
%% function then appends `child_opened` and starts. It does not call
%% the supervisor back.
-spec open_child_start(map()) -> {ok, pid()} | {ok, pid(), term()} | {error, term()}.
open_child_start(Opts) when is_map(Opts) ->
    Parent = maps:get(parent, Opts, undefined),
    Id = maps:get(id, Opts),
    case take_open(Parent, Id) of
        none ->
            sql_stream_store_actors:start_supervised(Opts);
        {append, Snap} ->
            append_then_start(Opts, Snap)
    end.

append_then_start(Opts, #{directory := Directory, expected := Expected}) ->
    ChildId = maps:get(id, Opts),
    case sql_stream_store_actors_id:validate(ChildId) of
        {error, bad_id} ->
            {error, bad_id};
        ok ->
            case already_open_directory(Directory, ChildId) of
                true ->
                    {error, already_open};
                false ->
                    write_opened(Opts, Expected)
            end
    end.

write_opened(Opts, Expected) ->
    ChildId = maps:get(id, Opts),
    Module = maps:get(module, Opts),
    Body = #{
        <<"id_original">> => ChildId,
        <<"module">> => atom_to_binary(Module, utf8),
        <<"args">> => maps:get(args, Opts, #{})
    },
    Store = maps:get(store, Opts),
    ParentId = maps:get(parent_id, Opts),
    case sql_stream_store_actors_io:append(Store, ParentId, Expected, <<"child_opened">>, Body) of
        {ok, Result} ->
            _ = insert_cursor_once(parent_state(Opts, Expected), Result),
            _ = continue_closed_stream(Store, ChildId),
            sql_stream_store_actors:start_supervised(Opts);
        {error, Reason} ->
            {error, Reason}
    end.

parent_state(Opts, Expected) ->
    #{
        store => maps:get(store, Opts),
        cursor => maps:get(cursor, Opts),
        id => maps:get(parent_id, Opts),
        expected => Expected
    }.

-define(OPEN_TOKENS, sql_stream_store_actors_open_tokens).

arm_open(Parent, Id, Snap) ->
    ensure_tokens(),
    ets:insert(?OPEN_TOKENS, {{Parent, Id}, Snap}),
    ok.

take_open(Parent, Id) ->
    ensure_tokens(),
    case ets:take(?OPEN_TOKENS, {Parent, Id}) of
        [{{Parent, Id}, Snap}] ->
            {append, Snap};
        [] ->
            none
    end.

clear_open(Parent, Id) ->
    ensure_tokens(),
    ets:delete(?OPEN_TOKENS, {Parent, Id}),
    ok.

open_pending(Parent, Id) ->
    ensure_tokens(),
    ets:member(?OPEN_TOKENS, {Parent, Id}).

ensure_tokens() ->
    case ets:whereis(?OPEN_TOKENS) of
        undefined ->
            try ets:new(?OPEN_TOKENS, [named_table, public, set])
            catch
                error:badarg ->
                    ok
            end;
        _ ->
            ok
    end.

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

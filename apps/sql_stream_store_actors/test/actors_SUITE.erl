%%%-------------------------------------------------------------------
%% @doc In-memory cases from "Tests that define done".
%%
%% The store is in-memory. The cursor is the ETS table. No dialect
%% application and no crypto application are on this code path.
%% A case that needs a `streams` row is not here.
%% @end
%%%-------------------------------------------------------------------

-module(actors_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    peer_utc_now/0,
    start_local_world/0,
    restart_same_id_no_second_id/1,
    local_and_global_same_binary/1,
    bad_id_rejected_before_append/1,
    prefix_ids_are_two_streams/1,
    close_and_reopen_same_stream/1,
    supervisor_stream_has_directory_not_child_state/1,
    edge_stream_has_state_not_child_opened/1,
    supervisor_state_on_own_stream/1,
    error_stream_is_poison_and_not_read_for_recovery/1,
    claim_events_on_actor_stream/1,
    tail_read_before_forward/1,
    empty_start_does_not_read_position_0/1,
    closed_tail_does_not_fold/1,
    other_tail_types_are_not_closed/1,
    shredded_tail_does_not_start/1,
    restart_folds_without_new_state/1,
    code_change_fact_is_applied_and_replayed/1,
    code_change_updates_statem_name/1,
    patch_upgrade_does_not_call_user_code_change/1,
    supervisor_code_change_writes_nothing/1,
    patch_modules_include_tree_shell_and_user/1,
    patch_appup_names_every_module/1,
    patch_appup_file_matches_upgrade/1,
    appup_loads_runtime_before_handler/1,
    relup_from_1_2_3_keeps_active_actor/1,
    legacy_domain_table_dropped_at_app_start/1,
    legacy_domain_table_dropped_at_code_change/1,
    drop_legacy_domain_table_survives_foreign_owner/1,
    handler_state_error_is_not_stored_as_domain/1,
    with_domain_keeps_last_copy_when_handler_gone/1,
    format_status_hides_secret_on_crash/1,
    format_status_default_hides_secret_on_crash/1,
    format_status_pure_supervisor_hides_secret/1,
    actor_status_hides_cursor_connect/1,
    domain_gone_after_normal_stop/1,
    domain_gone_after_shutdown/1,
    domain_gone_after_kill/1,
    command_lost_if_killed_before_append/1,
    two_appends_one_wins_loser_unregisters/1,
    open_then_kill_before_child_starts/1,
    closed_on_child_before_child_closed/1,
    stop_before_closed_comes_back/1,
    child_closed_does_not_close_supervisor/1,
    open_already_open_fails/1,
    close_already_closed_appends_nothing/1,
    nested_supervisor_comes_back/1,
    mid_tree_kill_children_come_back/1,
    claim_during_lease_is_wrong_expected_version/1,
    claim_after_lease_builds_tree/1,
    name_taken_is_already_started/1,
    claim_before_cursor_seen_by_backwards_read/1,
    fold_raise_supervisor_stays/1,
    error_stream_reference_shape/1,
    missing_module_does_not_exit_supervisor/1,
    restart_attempts_quarantine_once/1,
    already_started_release_does_not_quarantine/1,
    kill_after_error_before_quarantine/1,
    release_after_poison_event_gone/1,
    shred_leaves_error_stream/1,
    close_does_not_move_cursor_restart_advances/1,
    quarantine_does_not_move_cursor_past_open/1,
    all_closed_cursor_moves_past_prefix/1,
    missing_row_reads_from_zero/1,
    state_read_from_zero_directory_from_cursor/1,
    forced_cursor_past_open_skips_child/1,
    source_does_not_call_strong_rand/1,
    application_spec_has_no_crypto_or_dialect/1,
    static_children_open_once/1,
    one_for_all_restarts_the_sibling/1,
    one_for_one_leaves_the_sibling/1,
    simple_one_for_one_writes_nothing/1,
    replay_across_pages_keeps_state/1,
    replay_page_boundaries/1,
    replay_page_size_one/1,
    page_size_option_overrides_env/1,
    bad_page_size_rejected_without_value/1,
    write_during_replay_is_wrong_expected_version/1,
    replay_peak_memory_does_not_follow_length/1,
    live_commit_order_matches_replay/1,
    live_commit_across_page_matches_replay/1,
    live_and_replay_agree_for_page_sizes/1,
    appup_loads_io_before_runtime/1,
    relup_downgrade_to_1_2_5_keeps_actor/1,
    relup_from_1_2_0_keeps_active_actor/1,
    relup_downgrade_to_1_2_0_keeps_actor/1,
    relup_upgrade_window_from_1_2_5_keeps_command/1,
    relup_upgrade_window_from_1_2_0_keeps_command/1,
    relup_downgrade_window_to_1_2_5_keeps_command/1,
    relup_downgrade_window_to_1_2_0_keeps_command/1
]).

all() ->
    [
        restart_same_id_no_second_id,
        local_and_global_same_binary,
        bad_id_rejected_before_append,
        prefix_ids_are_two_streams,
        close_and_reopen_same_stream,
        supervisor_stream_has_directory_not_child_state,
        edge_stream_has_state_not_child_opened,
        supervisor_state_on_own_stream,
        error_stream_is_poison_and_not_read_for_recovery,
        claim_events_on_actor_stream,
        tail_read_before_forward,
        empty_start_does_not_read_position_0,
        closed_tail_does_not_fold,
        other_tail_types_are_not_closed,
        shredded_tail_does_not_start,
        restart_folds_without_new_state,
        code_change_fact_is_applied_and_replayed,
        code_change_updates_statem_name,
        patch_upgrade_does_not_call_user_code_change,
        supervisor_code_change_writes_nothing,
        patch_modules_include_tree_shell_and_user,
        patch_appup_names_every_module,
        patch_appup_file_matches_upgrade,
        appup_loads_runtime_before_handler,
        relup_from_1_2_3_keeps_active_actor,
        legacy_domain_table_dropped_at_app_start,
        legacy_domain_table_dropped_at_code_change,
        drop_legacy_domain_table_survives_foreign_owner,
        handler_state_error_is_not_stored_as_domain,
        with_domain_keeps_last_copy_when_handler_gone,
        format_status_hides_secret_on_crash,
        format_status_default_hides_secret_on_crash,
        format_status_pure_supervisor_hides_secret,
        actor_status_hides_cursor_connect,
        domain_gone_after_normal_stop,
        domain_gone_after_shutdown,
        domain_gone_after_kill,
        command_lost_if_killed_before_append,
        two_appends_one_wins_loser_unregisters,
        open_then_kill_before_child_starts,
        closed_on_child_before_child_closed,
        stop_before_closed_comes_back,
        child_closed_does_not_close_supervisor,
        open_already_open_fails,
        close_already_closed_appends_nothing,
        nested_supervisor_comes_back,
        mid_tree_kill_children_come_back,
        claim_during_lease_is_wrong_expected_version,
        claim_after_lease_builds_tree,
        name_taken_is_already_started,
        claim_before_cursor_seen_by_backwards_read,
        fold_raise_supervisor_stays,
        error_stream_reference_shape,
        missing_module_does_not_exit_supervisor,
        restart_attempts_quarantine_once,
        already_started_release_does_not_quarantine,
        kill_after_error_before_quarantine,
        release_after_poison_event_gone,
        shred_leaves_error_stream,
        close_does_not_move_cursor_restart_advances,
        quarantine_does_not_move_cursor_past_open,
        all_closed_cursor_moves_past_prefix,
        missing_row_reads_from_zero,
        state_read_from_zero_directory_from_cursor,
        forced_cursor_past_open_skips_child,
        source_does_not_call_strong_rand,
        application_spec_has_no_crypto_or_dialect,
        static_children_open_once,
        one_for_all_restarts_the_sibling,
        one_for_one_leaves_the_sibling,
        simple_one_for_one_writes_nothing,
        replay_across_pages_keeps_state,
        replay_page_boundaries,
        replay_page_size_one,
        page_size_option_overrides_env,
        bad_page_size_rejected_without_value,
        write_during_replay_is_wrong_expected_version,
        replay_peak_memory_does_not_follow_length,
        live_commit_order_matches_replay,
        live_commit_across_page_matches_replay,
        live_and_replay_agree_for_page_sizes,
        appup_loads_io_before_runtime,
        relup_downgrade_to_1_2_5_keeps_actor,
        relup_from_1_2_0_keeps_active_actor,
        relup_downgrade_to_1_2_0_keeps_actor,
        relup_upgrade_window_from_1_2_5_keeps_command,
        relup_upgrade_window_from_1_2_0_keeps_command,
        relup_downgrade_window_to_1_2_5_keeps_command,
        relup_downgrade_window_to_1_2_0_keeps_command
    ].

init_per_testcase(_Case, Config) ->
    case actors_ct:take_skip() of
        undefined ->
            [{world, actors_ct:store()} | Config];
        Reason ->
            {skip, Reason}
    end.

end_per_testcase(_Case, Config) ->
    lists:foreach(fun(Name) ->
        case global:whereis_name(Name) of
            Pid when is_pid(Pid) ->
                actors_ct:kill(Pid);
            _ ->
                ok
        end
    end, global:registered_names()),
    actors_ct:stop_store(?config(world, Config)),
    ok.

restart_same_id_no_second_id(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"actor-restart">>,
    {ok, Sup} = actors_ct:start(World, Id, actors_supervisor),
    Before = actors_ct:messages(Store, Id),
    {error, bad_child_spec} = supervisor:start_child(Sup, #{id => <<"child-1">>}),
    {error, bad_child_spec} = supervisor:start_child(Sup, {<<"child-1">>, actors_edge}),
    Before = actors_ct:messages(Store, Id),
    {ok, Child} = supervisor:start_child(Sup, {<<"child-1">>, {actors_edge, #{}}}),
    Child = global:whereis_name(<<"child-1">>),
    true = is_pid(Child),
    true = is_pid(global:whereis_name(Id)),
    [Opened] = [M || #stream_message{type = <<"child_opened">>} = M <- actors_ct:messages(Store, Id)],
    #{<<"id_original">> := <<"child-1">>} = actors_ct:body(Opened),
    false = maps:is_key(<<"id">>, actors_ct:body(Opened)),
    true = lists:all(fun(#stream_message{stream_id = S}) -> S =:= Id end, actors_ct:messages(Store, Id)),
    actors_ct:kill(Sup),
    actors_ct:wait_name(Id),
    {ok, Sup2} = actors_ct:start(World, Id, actors_supervisor),
    Sup2 = global:whereis_name(Id),
    true = is_pid(global:whereis_name(<<"child-1">>)),
    1 = actors_ct:count_type(Store, Id, <<"child_opened">>).

local_and_global_same_binary(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"same-binary">>,
    {ok, Global} = actors_ct:start(World, #{id => Id, module => actors_edge, register => global, renew_ms => 0}),
    ok = sql_stream_store_actors:command(Global, {add, 1}),
    actors_ct:kill(Global),
    actors_ct:wait_name(Id),
    {ok, Local} = actors_ct:start(World, #{
        id => Id,
        module => actors_edge,
        register => {local, actor_local_name},
        renew_ms => 0
    }),
    Local = whereis(actor_local_name),
    1 = sql_stream_store_actors:command(Local, get),
    true = lists:all(fun(#stream_message{stream_id = S}) -> S =:= Id end, actors_ct:messages(Store, Id)).

%% Too long, `$`, and `error:` are rejected before any append. A real
%% id is short. Do not write one near the column limit. SQL Server
%% indexes `IdOriginal`, and a value that fills `NVARCHAR(1000)` does
%% not fit that key. The error stream is `<<"error:", Id/binary>>` on
%% a normal id. That shape is `error_stream_reference_shape`.
bad_id_rejected_before_append(Config) ->
    World = world(Config),
    Store = store(World),
    TooLong = binary:copy(<<"b">>, 842),
    {error, bad_id} = actors_ct:start(World, TooLong, actors_edge),
    [] = actors_ct:messages(Store, TooLong),
    {error, bad_id} = actors_ct:start(World, <<"$nope">>, actors_edge),
    [] = actors_ct:messages(Store, <<"$nope">>),
    {error, bad_id} = actors_ct:start(World, <<"error:nope">>, actors_edge),
    [] = actors_ct:messages(Store, <<"error:nope">>).

prefix_ids_are_two_streams(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, A} = actors_ct:start(World, #{id => <<"pre">>, module => actors_edge, renew_ms => 0}),
    {ok, B} = actors_ct:start(World, #{id => <<"prefix">>, module => actors_edge, register => none, renew_ms => 0}),
    ok = sql_stream_store_actors:command(A, {add, 1}),
    ok = sql_stream_store_actors:command(B, {add, 2}),
    1 = sql_stream_store_actors:command(A, get),
    2 = sql_stream_store_actors:command(B, get),
    [<<"pre">>] = [M#stream_message.stream_id || M <- actors_ct:messages(Store, <<"pre">>), M#stream_message.type =:= <<"n">>],
    [<<"prefix">>] = [M#stream_message.stream_id || M <- actors_ct:messages(Store, <<"prefix">>), M#stream_message.type =:= <<"n">>].

close_and_reopen_same_stream(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"sup-reopen">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"again">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"again">>, {add, 1}),
    ok = sql_stream_store_actors:close_child(Sup, <<"again">>),
    ok = sql_stream_store_actors:open_child(Sup, <<"again">>, actors_edge, #{}),
    1 = sql_stream_store_actors:command(<<"again">>, get),
    ok = sql_stream_store_actors:command(<<"again">>, {add, 1}),
    2 = sql_stream_store_actors:command(<<"again">>, get),
    State = [M || #stream_message{type = <<"n">>} = M <- actors_ct:messages(Store, <<"again">>)],
    2 = length(State),
    <<"again">> = (hd(State))#stream_message.stream_id.

supervisor_stream_has_directory_not_child_state(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"dir">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"leaf">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"leaf">>, {add, 4}),
    ok = sql_stream_store_actors:close_child(Sup, <<"leaf">>),
    Types = actors_ct:types(Store, <<"dir">>),
    true = lists:member(<<"child_opened">>, Types),
    true = lists:member(<<"child_closed">>, Types),
    false = lists:member(<<"n">>, Types).

edge_stream_has_state_not_child_opened(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Edge} = actors_ct:start(World, <<"leaf-only">>, actors_edge),
    ok = sql_stream_store_actors:command(Edge, {add, 1}),
    Types = actors_ct:types(Store, <<"leaf-only">>),
    true = lists:member(<<"n">>, Types),
    false = lists:member(<<"child_opened">>, Types).

supervisor_state_on_own_stream(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"stateful">>, actors_supervisor),
    ok = sql_stream_store_actors:command(Sup, {add, 7}),
    ok = sql_stream_store_actors:open_child(Sup, <<"kid">>, actors_edge, #{}),
    Types = actors_ct:types(Store, <<"stateful">>),
    true = lists:member(<<"n">>, Types),
    true = lists:member(<<"child_opened">>, Types),
    7 = sql_stream_store_actors:command(Sup, get),
    [] = actors_ct:messages(Store, <<"stateful-state">>).

error_stream_is_poison_and_not_read_for_recovery(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    poison_append(Store, <<"bad-rec">>),
    {ok, Sup} = actors_ct:start(World, <<"sup-err">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"bad-rec">>, actors_poison, #{}),
    ErrorId = <<"error:bad-rec">>,
    [Message] = actors_ct:messages(inner(World), ErrorId),
    <<"poison">> = Message#stream_message.type,
    Before = length(actors_trace:calls(Store)),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"sup-err">>),
    {ok, _Sup2} = actors_ct:start(World, <<"sup-err">>, actors_supervisor),
    Recovery = lists:nthtail(Before, actors_trace:calls(Store)),
    Reads = [Call || {read_stream_backwards, <<"error:", _/binary>>, _, _, _} = Call <- Recovery],
    Forwards = [Call || {read_stream_forwards, <<"error:", _/binary>>, _, _, _} = Call <- Recovery],
    [] = Reads,
    [] = Forwards.

claim_events_on_actor_stream(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, _} = actors_ct:start(World, <<"claimer">>, actors_edge),
    Types = actors_ct:types(Store, <<"claimer">>),
    true = lists:member(<<"claimed">>, Types),
    [] = actors_ct:messages(Store, <<"claim:claimer">>).

tail_read_before_forward(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    {ok, _} = actors_ct:start(World, <<"tail">>, actors_edge),
    [First | _] = actors_trace:calls(Store),
    {read_stream_backwards, <<"tail">>, -1, 1, false} = First.

empty_start_does_not_read_position_0(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    {ok, Pid} = actors_ct:start(World, <<"empty">>, actors_edge),
    0 = sql_stream_store_actors:fold(Pid),
    Forwards = [C || {read_stream_forwards, <<"empty">>, _, _, _} = C <- actors_trace:calls(Store)],
    [] = Forwards.

closed_tail_does_not_fold(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    ok = sql_stream_store_actors:close_stream(Store, <<"gone">>),
    %% close_stream on a missing stream is a no-op. Append closed first.
    ok = append(Store, <<"shut">>, ?EXPECTED_VERSION_NO_STREAM, <<"state">>, #{<<"n">> => 1}),
    [Msg] = actors_ct:messages(Store, <<"shut">>),
    ok = append(Store, <<"shut">>, Msg#stream_message.stream_version, <<"closed">>, #{}),
    {error, closed} = actors_ct:start(World, <<"shut">>, actors_edge),
    Forwards = actor_forwards(Store, <<"shut">>),
    [] = Forwards.

other_tail_types_are_not_closed(Config) ->
    World = world(Config),
    Store = store(World),
    Types = [
        <<"state">>,
        <<"child_opened">>,
        <<"child_closed">>,
        <<"claimed">>,
        <<"renewed">>,
        <<"taken_over">>,
        <<"child_quarantined">>,
        <<"child_released">>
    ],
    lists:foreach(fun(Type) ->
        Id = <<"tail-", Type/binary>>,
        ok = append(Store, Id, ?EXPECTED_VERSION_NO_STREAM, Type, #{<<"n">> => 1}),
        {ok, Pid} = actors_ct:start(World, #{id => Id, module => actors_edge, register => none, renew_ms => 0}),
        true = is_pid(Pid),
        actors_ct:kill(Pid)
    end, Types).

shredded_tail_does_not_start(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    ok = append(Store, <<"shred">>, ?EXPECTED_VERSION_NO_STREAM, <<"state">>, #{<<"n">> => 1}),
    ok = actors_trace:shred(Store, <<"shred">>),
    {error, shredded} = actors_ct:start(World, <<"shred">>, actors_edge),
    Forwards = actor_forwards(Store, <<"shred">>),
    [] = Forwards.

code_change_fact_is_applied_and_replayed(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"upgrade">>,
    {ok, Pid} = actors_ct:start(World, Id, actors_edge),
    ok = sql_stream_store_actors:command(Pid, {add, 2}),
    ok = sys:suspend(Pid),
    ok = sys:change_code(Pid, sql_stream_store_actors_gen_server, v1, test_upgrade),
    ok = sys:resume(Pid),
    {upgraded, 2} = sql_stream_store_actors:fold(Pid),
    1 = actors_ct:count_type(Store, Id, <<"upgraded">>),
    ok = sys:suspend(Pid),
    ok = sys:change_code(Pid, sql_stream_store_actors_gen_server, v1, no_event),
    ok = sys:resume(Pid),
    1 = actors_ct:count_type(Store, Id, <<"upgraded">>),
    actors_ct:kill(Pid),
    actors_ct:wait_name(Id),
    {ok, Pid2} = actors_ct:start(World, Id, actors_edge),
    {upgraded, 2} = sql_stream_store_actors:command(Pid2, get).

code_change_updates_statem_name(Config) ->
    World = world(Config),
    {ok, Pid} = actors_ct:start(World, <<"statem-up">>, actors_statem),
    ok = sql_stream_store_actors:command(Pid, {add, 4}),
    {idle, 4} = sql_stream_store_actors:fold(Pid),
    ok = sys:suspend(Pid),
    ok = sys:change_code(Pid, sql_stream_store_actors_gen_statem, v1, test_upgrade),
    ok = sys:resume(Pid),
    {moved, {upgraded, 4}} = sql_stream_store_actors:fold(Pid),
    1 = actors_ct:count_type(store(World), <<"statem-up">>, <<"upgraded">>),
    actors_ct:kill(Pid),
    actors_ct:wait_name(<<"statem-up">>),
    {ok, Pid2} = actors_ct:start(World, <<"statem-up">>, actors_statem),
    {moved, {upgraded, 4}} = sql_stream_store_actors:fold(Pid2).

%% The same order as a relup: suspend, change_code, resume. A user
%% `code_change` that rejects the library Extra must not run.
patch_upgrade_does_not_call_user_code_change(Config) ->
    World = world(Config),
    {ok, Edge} = actors_ct:start(World, <<"patch-edge">>, actors_upgrade),
    {ok, Statem} = actors_ct:start(World, <<"patch-statem">>, actors_upgrade_statem),
    {ok, Sup} = actors_ct:start(World, <<"patch-sup">>, actors_upgrade_sup),
    ok = sql_stream_store_actors:command(Edge, {add, 2}),
    ok = sql_stream_store_actors:command(Statem, {add, 4}),
    ok = sql_stream_store_actors:command(Sup, {add, 3}),
    ok = patch_upgrade(),
    2 = sql_stream_store_actors:command(Edge, get),
    4 = sql_stream_store_actors:command(Statem, get),
    3 = sql_stream_store_actors:command(Sup, get),
    {idle, 4} = sql_stream_store_actors:fold(Statem),
    true = is_process_alive(Edge),
    true = is_process_alive(Statem),
    true = is_process_alive(Sup).

%% The user exports `code_change/3` and it would fail. It is not called.
%% The directory is not a user log.
supervisor_code_change_writes_nothing(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"patch-forward">>,
    {ok, Sup} = actors_ct:start(World, Id, actors_upgrade_sup),
    ok = sql_stream_store_actors:command(Sup, {add, 6}),
    Before = actors_ct:count_type(Store, Id, <<"n">>),
    ok = sys:suspend(Sup),
    ok = sys:change_code(Sup, sql_stream_store_actors_tree, v1, test_upgrade),
    ok = sys:resume(Sup),
    6 = sql_stream_store_actors:command(Sup, get),
    Before = actors_ct:count_type(Store, Id, <<"n">>),
    0 = actors_ct:count_type(Store, Id, <<"upgraded">>).

patch_modules_include_tree_shell_and_user(Config) ->
    World = world(Config),
    {ok, Sup} = actors_ct:start(World, <<"patch-mods">>, actors_pure),
    {ok, ShellSup} = actors_ct:start(World, <<"patch-mods-shell">>, actors_upgrade_sup),
    ok = sql_stream_store_actors:open_child(Sup, <<"patch-mods-edge">>, actors_edge, #{}),
    ok = sql_stream_store_actors:open_child(Sup, <<"patch-mods-sup">>, actors_pure, #{}),
    Children = supervisor:which_children(Sup),
    {_, EdgePid, worker, EdgeMods} = lists:keyfind(<<"patch-mods-edge">>, 1, Children),
    true = is_pid(EdgePid),
    true = lists:member(sql_stream_store_actors_gen_server, EdgeMods),
    true = lists:member(actors_edge, EdgeMods),
    {_, _, supervisor, SupMods} = lists:keyfind(<<"patch-mods-sup">>, 1, Children),
    true = lists:member(sql_stream_store_actors_tree, SupMods),
    true = lists:member(sql_stream_store_actors_supervisor, SupMods),
    true = lists:member(actors_pure, SupMods),
    Listed = supervisor:which_children(sql_stream_store_actors_upgrade),
    Shells = [
        Pid
        || {_, Pid, worker, Mods} <- Listed,
           Mods =:= [sql_stream_store_actors_supervisor],
           is_pid(Pid)
    ],
    true = Shells =/= [],
    Fronts = [
        Pid
        || {_, Pid, worker, Mods} <- Listed,
           lists:member(sql_stream_store_actors_tree, Mods),
           is_pid(Pid)
    ],
    true = lists:member(Sup, Fronts),
    true = lists:member(ShellSup, Fronts),
    Edges = [
        Pid
        || {_, Pid, worker, Mods} <- Listed,
           lists:member(sql_stream_store_actors_gen_server, Mods),
           is_pid(Pid)
    ],
    true = lists:member(EdgePid, Edges).

patch_appup_names_every_module(Config) ->
    _ = ?config(world, Config),
    {ok, Names} = file:list_dir(src_dir()),
    Mods = lists:sort([
        list_to_atom(filename:rootname(Name))
        || Name <- Names,
           filename:extension(Name) =:= ".erl"
    ]),
    Instructions = sql_stream_store_actors_appup:upgrade(),
    Down = sql_stream_store_actors_appup:downgrade(),
    Extra = sql_stream_store_actors_runtime:library_extra(),
    Named = lists:sort([instruction_mod(Instruction) || Instruction <- Instructions]),
    NamedDown = lists:sort([instruction_mod(Instruction) || Instruction <- Down]),
    Mods = Named,
    Mods = NamedDown,
    Updated = [
        sql_stream_store_actors,
        sql_stream_store_actors_gen_server,
        sql_stream_store_actors_gen_statem,
        sql_stream_store_actors_supervisor,
        sql_stream_store_actors_tree,
        sql_stream_store_actors_handler,
        sql_stream_store_actors_directory,
        sql_stream_store_actors_upgrade
    ],
    lists:foreach(fun(Mod) ->
        {update, Mod, {advanced, Extra}, soft_purge, soft_purge, []} =
            lists:keyfind(Mod, 2, Instructions)
    end, Updated).

patch_appup_file_matches_upgrade(Config) ->
    _ = ?config(world, Config),
    {ok, [{Vsn, Up, Down}]} = file:consult(appup_path()),
    "1.3.0" = Vsn,
    Instructions = sql_stream_store_actors_appup:upgrade(),
    Downgrade = sql_stream_store_actors_appup:downgrade(),
    true = lists:member({"1.2.0", Instructions}, Up),
    true = lists:member({"1.2.5", Instructions}, Up),
    true = lists:member({"1.2.0", Downgrade}, Down),
    true = lists:member({"1.2.5", Downgrade}, Down),
    false = lists:keymember(restart_new_emulator, 1, Instructions),
    false = lists:keymember(restart_new_emulator, 1, Downgrade).

%% Upgrade must load the new runtime before the handler starts
%% wrapping. Otherwise the old runtime stores `{domain, Domain}`.
appup_loads_runtime_before_handler(Config) ->
    _ = ?config(world, Config),
    Up = sql_stream_store_actors_appup:upgrade(),
    Down = sql_stream_store_actors_appup:downgrade(),
    Runtime = index_of_load(sql_stream_store_actors_runtime, Up),
    Handler = index_of_update(sql_stream_store_actors_handler, Up),
    true = Runtime < Handler,
    DownHandler = index_of_update(sql_stream_store_actors_handler, Down),
    DownRuntime = index_of_load(sql_stream_store_actors_runtime, Down),
    true = DownHandler < DownRuntime.

appup_loads_io_before_runtime(Config) ->
    _ = ?config(world, Config),
    Up = sql_stream_store_actors_appup:upgrade(),
    Down = sql_stream_store_actors_appup:downgrade(),
    true = index_of_load(sql_stream_store_actors_io, Up) <
        index_of_load(sql_stream_store_actors_runtime, Up),
    true = index_of_load(sql_stream_store_actors_runtime, Down) <
        index_of_load(sql_stream_store_actors_io, Down).

%% A live 1.2.5 actor must survive a relup to 1.3.0. Fold must stay
%% the bare domain, not `{domain, Domain}`.
relup_from_1_2_3_keeps_active_actor(Config) ->
    case code:ensure_loaded(sql_stream_store_in_memory_store) of
        {module, sql_stream_store_in_memory_store} ->
            relup_from_1_2_3(Config);
        {error, _} ->
            {skip, "relup peer needs the in-memory store"}
    end.

relup_from_1_2_3(Config) ->
    Priv = ?config(priv_dir, Config),
    Old = filename:join(Priv, "actors-1.2.3"),
    ok = compile_actors_tag("v1.2.5", Old),
    Paths = peer_paths(Old),
    {ok, Peer, _Node} = peer:start_link(#{
        connection => standard_io,
        args => lists:append([["-pa", Path] || Path <- Paths])
    }),
    try
        World = peer:call(Peer, ?MODULE, start_local_world, []),
        Pid = start_peer_actor(Peer, World),
        true = is_pid(Pid),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 3}]),
        3 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = apply_upgrade_on(Peer, code:lib_dir(sql_stream_store_actors)),
        true = peer:call(Peer, erlang, is_process_alive, [Pid]),
        Fold = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        3 = Fold,
        false = Fold =:= {domain, 3},
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        4 = peer:call(Peer, sql_stream_store_actors, fold, [Pid])
    after
        peer:stop(Peer)
    end.

%% A leftover public table from unpublished 1.2.1 must disappear when
%% the application starts.
legacy_domain_table_dropped_at_app_start(Config) ->
    _ = ?config(world, Config),
    create_legacy_domain_table(),
    true = ets:info(sql_stream_store_actors_domain) =/= undefined,
    ok = application:stop(sql_stream_store_actors),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    undefined = ets:info(sql_stream_store_actors_domain).

%% The same leftover table must disappear on a library `code_change`.
legacy_domain_table_dropped_at_code_change(Config) ->
    World = world(Config),
    {ok, Pid} = actors_ct:start(World, <<"legacy-code-change">>, actors_edge),
    create_legacy_domain_table(),
    true = ets:info(sql_stream_store_actors_domain) =/= undefined,
    Extra = sql_stream_store_actors_runtime:library_extra(),
    ok = sys:suspend(Pid),
    ok = sys:change_code(Pid, sql_stream_store_actors_gen_server, v1, Extra),
    ok = sys:resume(Pid),
    undefined = ets:info(sql_stream_store_actors_domain),
    true = is_process_alive(Pid).

%% `ets:delete` raises `badarg` when another process owns the named
%% table. Cleanup must return `ok` and must not raise.
drop_legacy_domain_table_survives_foreign_owner(Config) ->
    _ = ?config(world, Config),
    Parent = self(),
    Owner = spawn(fun() ->
        %% Protected: a non-owner cannot delete it, so cleanup must
        %% warn and still return `ok`.
        Tab = ets:new(sql_stream_store_actors_domain, [named_table, protected, set]),
        true = ets:insert(Tab, {secret, actors_secret:secret()}),
        Parent ! {legacy_owner, self()},
        receive
            stop ->
                ok
        end
    end),
    receive
        {legacy_owner, Owner} ->
            ok
    end,
    true = ets:info(sql_stream_store_actors_domain) =/= undefined,
    ok = logger:add_handler(legacy_drop_log, actors_secret, #{config => self()}),
    try
        ok = sql_stream_store_actors_runtime:drop_legacy_domain_table(),
        ok = sql_stream_store_actors_runtime:drop_legacy_domain_table(),
        Warning = wait_legacy_drop_warning(),
        false = contains_secret(Warning, actors_secret:secret())
    after
        _ = logger:remove_handler(legacy_drop_log),
        flush_logs()
    end,
    true = ets:info(sql_stream_store_actors_domain) =/= undefined,
    Owner ! stop,
    true = actors_ct:wait_dead(Owner),
    undefined = ets:info(sql_stream_store_actors_domain),
    ok = sql_stream_store_actors_runtime:drop_legacy_domain_table().

%% A missing handler makes `gen_event:call` return `{error, bad_module}`.
%% That tuple must not become the domain copy or the fold reply.
handler_state_error_is_not_stored_as_domain(Config) ->
    World = world(Config),
    {ok, Pid} = actors_ct:start(World, <<"handler-gone">>, actors_secret),
    Secret = actors_secret:secret(),
    ok = sql_stream_store_actors:command(Pid, {hold, Secret}),
    Domain = sql_stream_store_actors:command(Pid, domain),
    true = contains_secret(Domain, Secret),
    #{manager := Manager, domain := Stored} = sys:get_state(Pid),
    true = contains_secret(Stored, Secret),
    ok = gen_event:delete_handler(
        Manager, {sql_stream_store_actors_handler, behaviour}, kill
    ),
    Fold = try sql_stream_store_actors:fold(Pid) of
        Reply ->
            Reply
    catch
        _:_ ->
            crashed
    end,
    false = Fold =:= {error, bad_module},
    false = Fold =:= {error, {'EXIT', crashed}},
    case is_process_alive(Pid) of
        true ->
            After = sys:get_state(Pid),
            false = maps:get(domain, After, undefined) =:= {error, bad_module},
            false = maps:get(domain, After, undefined) =:= {domain, {error, bad_module}};
        false ->
            ok
    end.

%% Events may already be saved when the refresh runs. A failed read
%% must keep the last copy instead of crashing the caller. Cover the
%% real `bad_module` and handler-crash exits.
with_domain_keeps_last_copy_when_handler_gone(Config) ->
    World = world(Config),
    Secret = actors_secret:secret(),
    {ok, Missing} = actors_ct:start(World, <<"domain-bad-module">>, actors_secret),
    ok = sql_stream_store_actors:command(Missing, {hold, Secret}),
    State = sys:get_state(Missing),
    Kept = maps:get(domain, State),
    true = contains_secret(Kept, Secret),
    Manager = maps:get(manager, State),
    ok = gen_event:delete_handler(
        Manager, {sql_stream_store_actors_handler, behaviour}, kill
    ),
    try sql_stream_store_actors_runtime:handler_state(State) of
        MissingReply ->
            error({handler_state_should_fail, MissingReply})
    catch
        error:{handler_state, bad_module} ->
            ok
    end,
    #{domain := Kept} = sql_stream_store_actors_runtime:with_domain(State),
    {ok, CrashPid} = actors_ct:start(World, <<"domain-handler-exit">>, actors_secret),
    ok = sql_stream_store_actors:command(CrashPid, {hold, Secret}),
    CrashState = sys:get_state(CrashPid),
    CrashKept = maps:get(domain, CrashState),
    CrashManager = maps:get(manager, CrashState),
    Saved = sys:get_state(CrashManager),
    crash_behaviour_handler(CrashManager),
    try
        try sql_stream_store_actors_runtime:handler_state(CrashState) of
            CrashReply ->
                error({handler_state_should_fail, CrashReply})
        catch
            error:{handler_state, handler_exit} = Reason ->
                false = contains_secret(Reason, Secret),
                ok;
            error:{handler_state, bad_module} ->
                %% The handler may already have left after the crash.
                ok
        end,
        #{domain := CrashKept} = sql_stream_store_actors_runtime:with_domain(CrashState)
    after
        restore_manager_state(CrashManager, Saved),
        actors_ct:kill(Missing),
        actors_ct:kill(CrashPid)
    end.

%% User `format_status/1` must run. The secret is in domain state and
%% in the last command. Neither `sys:get_status/1` nor the crash log
%% may print it.
format_status_hides_secret_on_crash(Config) ->
    assert_secret_hidden(Config, <<"secret-hide">>, actors_secret).

%% No user `format_status`. The shell default still hides the secret.
format_status_default_hides_secret_on_crash(Config) ->
    assert_secret_hidden(Config, <<"secret-plain">>, actors_secret_plain).

%% The adapter is not a process. The cursor, including `connect`,
%% lives in the actor runtime map. Status must not print that fun.
actor_status_hides_cursor_connect(Config) ->
    World = world(Config),
    {cursor, _Mod, State} = maps:get(cursor, World),
    case is_map(State) andalso maps:is_key(connect, State) of
        false ->
            {skip, "in-memory cursor has no connect fun"};
        true ->
            Connect = maps:get(connect, State),
            true = is_function(Connect, 0),
            Printed = iolist_to_binary(io_lib:format("~p", [Connect])),
            {ok, Pid} = actors_ct:start(World, <<"cursor-connect">>, actors_edge),
            Status = sys:get_status(Pid),
            Text = iolist_to_binary(io_lib:format("~0p", [Status])),
            false = binary:match(Text, Printed) =/= nomatch,
            ok = sql_stream_store_actors:close(Pid)
    end.

%% A supervisor with no `handle_call/3` keeps the runtime map in the
%% registered tree. That process must hide the seed the same way.
format_status_pure_supervisor_hides_secret(Config) ->
    World = world(Config),
    Secret = actors_secret:secret(),
    {ok, Pid} = actors_ct:start(World, #{
        id => <<"secret-pure">>,
        module => actors_pure,
        register => none,
        args => #{secret => Secret}
    }),
    Domain = sql_stream_store_actors:fold(Pid),
    true = contains_secret(Domain, Secret),
    Status = sys:get_status(Pid),
    false = contains_secret(Status, Secret),
    true = is_pid(Pid),
    ok = sql_stream_store_actors:close(Pid).

%% Normal stop runs terminate. No domain copy may remain, and no
%% other process may read one.
domain_gone_after_normal_stop(Config) ->
    assert_domain_gone(Config, <<"secret-stop">>, fun(Pid) ->
        ok = gen_server:stop(Pid)
    end).

%% Shutdown is a real exit. It is not the crash-report case.
domain_gone_after_shutdown(Config) ->
    assert_domain_gone(Config, <<"secret-shutdown">>, fun(Pid) ->
        exit(Pid, shutdown)
    end).

%% Kill skips terminate. Leftover state is still forbidden. This is
%% not the crash-report test.
domain_gone_after_kill(Config) ->
    assert_domain_gone(Config, <<"secret-kill">>, fun(Pid) ->
        exit(Pid, kill)
    end).

restart_folds_without_new_state(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"fold-me">>,
    {ok, Pid} = actors_ct:start(World, Id, actors_edge),
    ok = sql_stream_store_actors:command(Pid, {add, 3}),
    1 = actors_ct:count_type(Store, Id, <<"n">>),
    actors_ct:kill(Pid),
    actors_ct:wait_name(Id),
    {ok, Pid2} = actors_ct:start(World, Id, actors_edge),
    3 = sql_stream_store_actors:command(Pid2, get),
    1 = actors_ct:count_type(Store, Id, <<"n">>).

command_lost_if_killed_before_append(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"mailbox">>,
    {ok, Pid} = actors_ct:start(World, Id, actors_edge),
    spawn(fun() ->
        try sql_stream_store_actors:command(Pid, block) catch _:_ -> ok end
    end),
    true = actors_ct:wait(fun() ->
        process_info(Pid, status) =:= {status, waiting}
    end),
    actors_ct:kill(Pid),
    actors_ct:wait_name(Id),
    {ok, Pid2} = actors_ct:start(World, Id, actors_edge),
    0 = sql_stream_store_actors:command(Pid2, get),
    0 = actors_ct:count_type(Store, Id, <<"n">>).

two_appends_one_wins_loser_unregisters(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"race">>,
    {ok, A} = actors_ct:start(World, #{id => Id, module => actors_edge, register => global, renew_ms => 0}),
    {ok, _B} = actors_ct:start(World, #{id => Id, module => actors_edge, register => none, renew_ms => 0}),
    {error, wrong_expected_version} = sql_stream_store_actors:command(A, {add, 1}),
    true = actors_ct:wait_dead(A),
    undefined = global:whereis_name(Id),
    0 = actors_ct:count_type(Store, Id, <<"n">>).

open_then_kill_before_child_starts(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"late">>, actors_supervisor),
    Version = sql_stream_store_actors:version(Sup),
    ok = append(Store, <<"late">>, Version, <<"child_opened">>, #{
        <<"id_original">> => <<"newborn">>,
        <<"module">> => <<"actors_edge">>,
        <<"args">> => #{}
    }),
    [] = actors_ct:messages(Store, <<"newborn">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"late">>),
    {ok, _} = actors_ct:start(World, <<"late">>, actors_supervisor),
    true = is_pid(global:whereis_name(<<"newborn">>)),
    0 = sql_stream_store_actors:command(<<"newborn">>, get).

closed_on_child_before_child_closed(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"half-close">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"c">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"c">>, {add, 1}),
    ChildVersion = sql_stream_store_actors:version(global:whereis_name(<<"c">>)),
    ok = append(Store, <<"c">>, ChildVersion, <<"closed">>, #{}),
    %% The add already re-read its committed fact to notify. The restart
    %% must not fold the closed child.
    Before = length(actors_trace:calls(Store)),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"half-close">>),
    {ok, _} = actors_ct:start(World, <<"half-close">>, actors_supervisor),
    undefined = global:whereis_name(<<"c">>),
    true = lists:member(<<"child_closed">>, actors_ct:types(Store, <<"half-close">>)),
    Recovery = lists:nthtail(Before, actors_trace:calls(Store)),
    Forwards = [
        Call || {read_stream_forwards, <<"c">>, _, Count, _} = Call <- Recovery,
        Count =/= 1000
    ],
    [] = Forwards.

stop_before_closed_comes_back(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"safe">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"back">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"back">>, {add, 2}),
    Child = global:whereis_name(<<"back">>),
    exit(Child, kill),
    actors_ct:wait_dead(Child),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"safe">>),
    {ok, _} = actors_ct:start(World, <<"safe">>, actors_supervisor),
    2 = sql_stream_store_actors:command(<<"back">>, get),
    false = lists:member(<<"closed">>, actors_ct:types(Store, <<"back">>)).

child_closed_does_not_close_supervisor(Config) ->
    World = world(Config),
    {ok, Sup} = actors_ct:start(World, <<"still">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"a">>, actors_edge, #{}),
    ok = sql_stream_store_actors:open_child(Sup, <<"b">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"a">>, {add, 1}),
    ok = sql_stream_store_actors:command(<<"b">>, {add, 9}),
    ok = sql_stream_store_actors:close_child(Sup, <<"a">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"still">>),
    {ok, _} = actors_ct:start(World, <<"still">>, actors_supervisor),
    undefined = global:whereis_name(<<"a">>),
    9 = sql_stream_store_actors:command(<<"b">>, get).

open_already_open_fails(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"once">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"only">>, actors_edge, #{}),
    {error, already_open} = sql_stream_store_actors:open_child(Sup, <<"only">>, actors_edge, #{}),
    1 = actors_ct:count_type(Store, <<"once">>, <<"child_opened">>).

close_already_closed_appends_nothing(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, _} = actors_ct:start(World, <<"closer">>, actors_edge),
    ok = sql_stream_store_actors:close(global:whereis_name(<<"closer">>)),
    1 = actors_ct:count_type(Store, <<"closer">>, <<"closed">>),
    ok = sql_stream_store_actors:close_stream(Store, <<"closer">>),
    1 = actors_ct:count_type(Store, <<"closer">>, <<"closed">>).

nested_supervisor_comes_back(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, Root} = actors_ct:start(World, <<"root">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Root, <<"mid">>, actors_supervisor, #{}),
    Mid = global:whereis_name(<<"mid">>),
    ok = sql_stream_store_actors:open_child(Mid, <<"edge">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"edge">>, {add, 6}),
    RootOpens = actors_ct:count_type(Store, <<"root">>, <<"child_opened">>),
    MidOpens = actors_ct:count_type(Store, <<"mid">>, <<"child_opened">>),
    actors_ct:kill(Root),
    actors_ct:wait_name(<<"root">>),
    actors_ct:wait_name(<<"mid">>),
    actors_ct:wait_name(<<"edge">>),
    {ok, _} = actors_ct:start(World, <<"root">>, actors_supervisor),
    true = is_pid(global:whereis_name(<<"mid">>)),
    6 = sql_stream_store_actors:command(<<"edge">>, get),
    RootOpens = actors_ct:count_type(Store, <<"root">>, <<"child_opened">>),
    MidOpens = actors_ct:count_type(Store, <<"mid">>, <<"child_opened">>).

mid_tree_kill_children_come_back(Config) ->
    World = world(Config),
    {ok, Root} = actors_ct:start(World, <<"root2">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Root, <<"mid2">>, actors_supervisor, #{}),
    Mid = global:whereis_name(<<"mid2">>),
    ok = sql_stream_store_actors:open_child(Mid, <<"edge2">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"edge2">>, {add, 4}),
    sys:terminate(Mid, crash),
    true = actors_ct:wait(fun() ->
        case global:whereis_name(<<"mid2">>) of
            Pid when is_pid(Pid), Pid =/= Mid ->
                is_process_alive(Pid);
            _ ->
                false
        end
    end),
    true = actors_ct:wait(fun() ->
        case global:whereis_name(<<"edge2">>) of
            Pid when is_pid(Pid) ->
                is_process_alive(Pid);
            _ ->
                false
        end
    end),
    4 = sql_stream_store_actors:command(<<"edge2">>, get),
    Mid2 = global:whereis_name(<<"mid2">>),
    true = Mid2 =/= Mid,
    true = is_process_alive(Root).

claim_during_lease_is_wrong_expected_version(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"leased">>,
    {ok, A} = actors_ct:start(World, #{id => Id, module => actors_edge, renew_ms => 0, lease_ms => 60000}),
    Version = sql_stream_store_actors:version(A),
    {error, wrong_expected_version} = sql_stream_store_actors:claim(Store, Id, #{
        expected_version => Version,
        observed_at => erlang:monotonic_time(millisecond),
        lease_ms => 60000
    }),
    A = global:whereis_name(Id),
    false = lists:member(<<"taken_over">>, actors_ct:types(Store, Id)),
    true = is_process_alive(A).

claim_after_lease_builds_tree(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"takeover">>,
    {ok, A} = actors_ct:start(World, #{id => Id, module => actors_supervisor, renew_ms => 0, lease_ms => 40}),
    ok = sql_stream_store_actors:open_child(A, <<"kept">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"kept">>, {add, 1}),
    ObservedAt = erlang:monotonic_time(millisecond),
    global:unregister_name(Id),
    timer:sleep(50),
    {ok, B} = actors_ct:start(World, #{
        id => Id,
        module => actors_supervisor,
        challenge => true,
        observed_at => ObservedAt,
        lease_ms => 40,
        renew_ms => 0
    }),
    true = is_pid(B),
    true = lists:member(<<"taken_over">>, actors_ct:types(Store, Id)),
    1 = sql_stream_store_actors:command(<<"kept">>, get),
    {error, wrong_expected_version} = sql_stream_store_actors:command(A, {add, 1}),
    true = actors_ct:wait_dead(A).

name_taken_is_already_started(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"held-name">>,
    {ok, A} = actors_ct:start(World, Id, actors_supervisor),
    {already_started, A} = actors_ct:start(World, Id, actors_supervisor),
    1 = actors_ct:count_type(Store, Id, <<"claimed">>),
    [] = actors_ct:messages(Store, <<"error:", Id/binary>>),
    false = lists:member(<<"child_quarantined">>, actors_ct:types(Store, Id)).

claim_before_cursor_seen_by_backwards_read(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    Id = <<"cursor-claim">>,
    {ok, Sup} = actors_ct:start(World, Id, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"ca">>, actors_edge, #{}),
    ok = sql_stream_store_actors:open_child(Sup, <<"cb">>, actors_edge, #{}),
    ok = sql_stream_store_actors:close_child(Sup, <<"ca">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(Id),
    {ok, _} = actors_ct:start(World, Id, actors_supervisor),
    %% Cursor is past the first claim after this restart's fold. Kill and
    %% start once more so the claim sits before the stored bound.
    actors_ct:kill(global:whereis_name(Id)),
    actors_ct:wait_name(Id),
    {ok, _} = actors_ct:start(World, Id, actors_supervisor),
    true = lists:member(<<"taken_over">>, actors_ct:types(Store, Id)),
    Scan = [
        C || {read_stream_backwards, ClaimId, _, Count, _} = C <- actors_trace:calls(Store),
        ClaimId =:= Id, Count =/= 1
    ],
    true = Scan =/= [].

fold_raise_supervisor_stays(Config) ->
    World = world(Config),
    Store = store(World),
    poison_append(Store, <<"bad">>),
    {ok, Sup} = actors_ct:start(World, <<"alive">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"good">>, actors_edge, #{}),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"bad">>, actors_poison, #{}),
    true = is_process_alive(Sup),
    0 = sql_stream_store_actors:command(<<"good">>, get),
    Kids = supervisor:which_children(Sup),
    false = lists:keymember(<<"bad">>, 1, Kids),
    true = lists:keymember(<<"good">>, 1, Kids).

error_stream_reference_shape(Config) ->
    World = world(Config),
    Store = store(World),
    poison_append(Store, <<"shaped">>),
    {ok, Sup} = actors_ct:start(World, <<"shape-sup">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"shaped">>, actors_poison, #{}),
    [Poison] = [M || #stream_message{type = <<"state">>} = M <- actors_ct:messages(Store, <<"shaped">>)],
    [Error] = actors_ct:messages(Store, <<"error:shaped">>),
    Body = actors_ct:body(Error),
    <<"shaped">> = maps:get(<<"id_original">>, Body),
    Version = Poison#stream_message.stream_version,
    Version = maps:get(<<"stream_version">>, Body),
    MessageId = Poison#stream_message.message_id,
    MessageId = maps:get(<<"message_id">>, Body),
    Position = Poison#stream_message.position,
    Position = maps:get(<<"position">>, Body),
    <<"fold_failed">> = maps:get(<<"kind">>, Body),
    false = maps:is_key(<<"json_data">>, Body),
    false = maps:is_key(<<"json_metadata">>, Body),
    false = maps:is_key(<<"args">>, Body),
    false = maps:is_key(<<"exception">>, Body),
    nomatch = binary:match(Error#stream_message.json_data, <<"poison_fold">>),
    nomatch = binary:match(Error#stream_message.json_metadata, <<"poison">>).

missing_module_does_not_exit_supervisor(Config) ->
    World = world(Config),
    {ok, Sup} = actors_ct:start(World, <<"mod-sup">>, actors_supervisor),
    {error, <<"start_failed">>} = sql_stream_store_actors:open_child(Sup, <<"missing">>, actors_not_loaded, #{}),
    true = is_process_alive(Sup).

restart_attempts_quarantine_once(Config) ->
    World = world(Config),
    Store = store(World),
    poison_append(Store, <<"q">>),
    {ok, Sup} = actors_ct:start(World, <<"qsup">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"q">>, actors_poison, #{}),
    1 = length(actors_ct:messages(Store, <<"error:q">>)),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"qsup">>),
    {ok, Sup2} = actors_ct:start(World, <<"qsup">>, actors_supervisor),
    true = is_process_alive(Sup2),
    2 = length(actors_ct:messages(Store, <<"error:q">>)),
    #{<<"q">> := #{status := quarantined}} = sql_stream_store_actors:directory(Sup2),
    1 = actors_ct:count_type(Store, <<"qsup">>, <<"child_quarantined">>).

already_started_release_does_not_quarantine(Config) ->
    World = world(Config),
    Store = store(World),
    {ok, _Edge} = actors_ct:start(World, <<"running">>, actors_edge),
    ok = append(Store, <<"rel-sup">>, ?EXPECTED_VERSION_NO_STREAM, <<"child_opened">>, #{
        <<"id_original">> => <<"running">>,
        <<"module">> => <<"actors_edge">>,
        <<"args">> => #{}
    }),
    [Opened] = actors_ct:messages(Store, <<"rel-sup">>),
    ok = append(Store, <<"rel-sup">>, Opened#stream_message.stream_version, <<"child_quarantined">>, #{
        <<"id_original">> => <<"running">>
    }),
    {ok, Sup} = actors_ct:start(World, <<"rel-sup">>, actors_supervisor),
    true = is_process_alive(Sup),
    [] = actors_ct:messages(Store, <<"error:running">>),
    #{<<"running">> := #{status := open}} = sql_stream_store_actors:directory(Sup),
    true = lists:member(<<"child_released">>, actors_ct:types(Store, <<"rel-sup">>)).

kill_after_error_before_quarantine(Config) ->
    World = world(Config),
    Store = store(World),
    poison_append(Store, <<"gap">>),
    ok = append(Store, <<"gap-sup">>, ?EXPECTED_VERSION_NO_STREAM, <<"child_opened">>, #{
        <<"id_original">> => <<"gap">>,
        <<"module">> => <<"actors_poison">>,
        <<"args">> => #{}
    }),
    {ok, _} = sql_stream_store_actors_io:append_any(Store, <<"error:gap">>, <<"poison">>, #{
        <<"id_original">> => <<"gap">>,
        <<"kind">> => <<"fold_failed">>
    }),
    {ok, Sup} = actors_ct:start(World, <<"gap-sup">>, actors_supervisor),
    true = is_process_alive(Sup),
    true = lists:member(<<"child_quarantined">>, actors_ct:types(Store, <<"gap-sup">>)),
    #{<<"gap">> := #{status := quarantined}} = sql_stream_store_actors:directory(Sup).

release_after_poison_event_gone(Config) ->
    World = world(Config),
    Store = store(World),
    poison_append(Store, <<"cleared">>),
    [Poison] = actors_ct:messages(Store, <<"cleared">>),
    {ok, Sup} = actors_ct:start(World, <<"clear-sup">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"cleared">>, actors_poison, #{}),
    ok = sql_stream_store:delete_message(Store, <<"cleared">>, Poison#stream_message.message_id),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"clear-sup">>),
    {ok, Sup2} = actors_ct:start(World, <<"clear-sup">>, actors_supervisor),
    true = is_pid(global:whereis_name(<<"cleared">>)),
    #{<<"cleared">> := #{status := open}} = sql_stream_store_actors:directory(Sup2),
    true = lists:member(<<"child_released">>, actors_ct:types(Store, <<"clear-sup">>)).

shred_leaves_error_stream(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    poison_append(Store, <<"shred-child">>),
    {ok, Sup} = actors_ct:start(World, <<"shred-sup">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"shred-child">>, actors_poison, #{}),
    [Ref] = actors_ct:messages(Store, <<"error:shred-child">>),
    ok = actors_trace:shred(Store, <<"shred-child">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"shred-sup">>),
    {ok, Sup2} = actors_ct:start(World, <<"shred-sup">>, actors_supervisor),
    [Ref] = actors_ct:messages(Store, <<"error:shred-child">>),
    {error, shredded} = sql_stream_store:read_stream_backwards(Store, <<"shred-child">>, -1, 1, false),
    ShredTypes = actors_ct:types(inner(World), <<"shred-sup">>),
    {true, ShredTypes} = {lists:member(<<"child_closed">>, ShredTypes), ShredTypes},
    undefined = global:whereis_name(<<"shred-child">>),
    true = is_process_alive(Sup2).

close_does_not_move_cursor_restart_advances(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    Cursor = cursor(World),
    {ok, Sup} = actors_ct:start(World, <<"cur">>, actors_pure),
    ok = sql_stream_store_actors:open_child(Sup, <<"A">>, actors_edge, #{}),
    {ok, {AVersion, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"cur">>),
    ok = sql_stream_store_actors:open_child(Sup, <<"B">>, actors_edge, #{}),
    {ok, {AVersion, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"cur">>),
    ok = sql_stream_store_actors:close_child(Sup, <<"A">>),
    {ok, {AVersion, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"cur">>),
    ok = sql_stream_store_actors:open_child(Sup, <<"C">>, actors_edge, #{}),
    {ok, {AVersion, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"cur">>),
    BVersion = open_version(Store, <<"cur">>, <<"B">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"cur">>),
    {ok, _} = actors_ct:start(World, <<"cur">>, actors_pure),
    undefined = global:whereis_name(<<"A">>),
    true = is_pid(global:whereis_name(<<"B">>)),
    {ok, {Advanced, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"cur">>),
    true = Advanced >= BVersion,
    actors_ct:kill(global:whereis_name(<<"cur">>)),
    actors_ct:wait_name(<<"cur">>),
    {ok, _} = actors_ct:start(World, <<"cur">>, actors_pure),
    Froms = actor_froms(Store, <<"cur">>),
    true = lists:member(Advanced, Froms),
    false = lists:member(0, Froms).

quarantine_does_not_move_cursor_past_open(Config) ->
    World = world(Config),
    Store = store(World),
    Cursor = cursor(World),
    {ok, Sup} = actors_ct:start(World, <<"qcur">>, actors_pure),
    ok = sql_stream_store_actors:open_child(Sup, <<"A">>, actors_edge, #{}),
    ok = sql_stream_store_actors:open_child(Sup, <<"B">>, actors_edge, #{}),
    ok = sql_stream_store_actors:close_child(Sup, <<"A">>),
    BVersion = open_version(Store, <<"qcur">>, <<"B">>),
    poison_append(Store, <<"B">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"qcur">>),
    {ok, Sup2} = actors_ct:start(World, <<"qcur">>, actors_pure),
    {ok, {AtB, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"qcur">>),
    true = AtB =< BVersion,
    #{<<"B">> := #{status := quarantined}} = sql_stream_store_actors:directory(Sup2),
    actors_ct:kill(Sup2),
    actors_ct:wait_name(<<"qcur">>),
    {ok, Sup3} = actors_ct:start(World, <<"qcur">>, actors_pure),
    {ok, {Still, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"qcur">>),
    true = Still =< BVersion,
    #{<<"B">> := #{status := quarantined}} = sql_stream_store_actors:directory(Sup3).

all_closed_cursor_moves_past_prefix(Config) ->
    World = actors_ct:trace(world(Config)),
    Cursor = cursor(World),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"allc">>, actors_pure),
    ok = sql_stream_store_actors:open_child(Sup, <<"A">>, actors_edge, #{}),
    ok = sql_stream_store_actors:close_child(Sup, <<"A">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"allc">>),
    {ok, _} = actors_ct:start(World, <<"allc">>, actors_pure),
    {ok, {Past, _}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"allc">>),
    true = Past > 0,
    actors_ct:kill(global:whereis_name(<<"allc">>)),
    actors_ct:wait_name(<<"allc">>),
    {ok, _} = actors_ct:start(World, <<"allc">>, actors_pure),
    Froms = [From || {read_stream_forwards, <<"allc">>, From, _, _} <- actors_trace:calls(Store)],
    true = lists:member(Past, Froms),
    false = lists:member(0, Froms).

missing_row_reads_from_zero(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    Cursor = cursor(World),
    {ok, Sup} = actors_ct:start(World, <<"norow">>, actors_pure),
    Version = sql_stream_store_actors:version(Sup),
    ok = append(Store, <<"norow">>, Version, <<"child_opened">>, #{
        <<"id_original">> => <<"seen">>,
        <<"module">> => <<"actors_edge">>,
        <<"args">> => #{}
    }),
    {ok, none} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"norow">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"norow">>),
    {ok, _} = actors_ct:start(World, <<"norow">>, actors_pure),
    true = is_pid(global:whereis_name(<<"seen">>)),
    {ok, {_Version, _Pos}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"norow">>),
    true = lists:member(0, [From || {read_stream_forwards, <<"norow">>, From, _, _} <- actors_trace:calls(Store)]).

state_read_from_zero_directory_from_cursor(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    {ok, Sup} = actors_ct:start(World, <<"split">>, actors_supervisor),
    ok = sql_stream_store_actors:command(Sup, {add, 5}),
    ok = sql_stream_store_actors:open_child(Sup, <<"A">>, actors_edge, #{}),
    AVersion = open_version(Store, <<"split">>, <<"A">>),
    ok = sql_stream_store_actors:close_child(Sup, <<"A">>),
    ok = sql_stream_store_actors:open_child(Sup, <<"B">>, actors_edge, #{}),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"split">>),
    {ok, Sup2} = actors_ct:start(World, <<"split">>, actors_supervisor),
    5 = sql_stream_store_actors:command(Sup2, get),
    Froms = [From || {read_stream_forwards, <<"split">>, From, _, _} <- actors_trace:calls(Store)],
    true = lists:member(0, Froms),
    true = lists:any(fun(From) -> From >= AVersion end, Froms).

forced_cursor_past_open_skips_child(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    Cursor = cursor(World),
    {ok, Sup} = actors_ct:start(World, <<"skip">>, actors_pure),
    ok = sql_stream_store_actors:open_child(Sup, <<"A">>, actors_edge, #{}),
    ok = sql_stream_store_actors:open_child(Sup, <<"B">>, actors_edge, #{}),
    ok = sql_stream_store_actors_cursor:force(Cursor, <<"skip">>, 1000, 1000),
    {ok, {1000, 1000}} = sql_stream_store_actors_cursor:read_cursor(Cursor, <<"skip">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"skip">>),
    {ok, _} = actors_ct:start(World, <<"skip">>, actors_pure),
    undefined = global:whereis_name(<<"A">>),
    undefined = global:whereis_name(<<"B">>),
    true = lists:member(1000, [From || {read_stream_forwards, <<"skip">>, From, _, _} <- actors_trace:calls(Store)]).

source_does_not_call_strong_rand(Config) ->
    _ = ?config(world, Config),
    Src = src_dir(),
    {ok, Names} = file:list_dir(Src),
    Hits = lists:foldl(fun(Name, Acc) ->
        Path = filename:join(Src, Name),
        {ok, Bin} = file:read_file(Path),
        case binary:match(Bin, <<"crypto:strong_rand_bytes">>) of
            nomatch ->
                Acc;
            _ ->
                [Name | Acc]
        end
    end, [], [N || N <- Names, filename:extension(N) =:= ".erl"]),
    [] = Hits.

application_spec_has_no_crypto_or_dialect(Config) ->
    _ = ?config(world, Config),
    {ok, Keys} = application:get_all_key(sql_stream_store_actors),
    Apps = proplists:get_value(applications, Keys),
    false = lists:member(crypto, Apps),
    false = lists:member(sql_stream_store_crypto, Apps),
    false = lists:member(sql_stream_store_actors_postgres, Apps),
    false = lists:member(sql_stream_store_postgres, Apps),
    false = lists:member(sql_stream_store_in_memory, Apps).

static_children_open_once(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"static-sup">>,
    Child = <<"static-1">>,
    {ok, Sup} = actors_ct:start(World, #{
        id => Id,
        module => actors_flags,
        args => #{
            flags => #{strategy => one_for_one, intensity => 3, period => 10},
            children => [{Child, {actors_edge, #{}}}]
        }
    }),
    true = is_pid(global:whereis_name(Child)),
    [{Child, Pid, worker, _}] = supervisor:which_children(Sup),
    true = is_pid(Pid),
    1 = actors_ct:count_type(Store, Id, <<"child_opened">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(Id),
    {ok, Sup2} = actors_ct:start(World, #{
        id => Id,
        module => actors_flags,
        args => #{
            flags => #{strategy => one_for_one, intensity => 3, period => 10},
            children => [{Child, {actors_edge, #{}}}]
        }
    }),
    true = is_pid(Sup2),
    true = is_pid(global:whereis_name(Child)),
    1 = actors_ct:count_type(Store, Id, <<"child_opened">>).

one_for_all_restarts_the_sibling(Config) ->
    World = world(Config),
    {A, B} = strategy_pair(World, <<"all-sup">>, one_for_all, <<"all-a">>, <<"all-b">>),
    exit(A, kill),
    true = actors_ct:wait(fun() -> replaced(A, <<"all-a">>) andalso replaced(B, <<"all-b">>) end).

one_for_one_leaves_the_sibling(Config) ->
    World = world(Config),
    {A, B} = strategy_pair(World, <<"one-sup">>, one_for_one, <<"one-a">>, <<"one-b">>),
    exit(A, kill),
    true = actors_ct:wait(fun() -> replaced(A, <<"one-a">>) end),
    B = global:whereis_name(<<"one-b">>).

simple_one_for_one_writes_nothing(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"simple-sup">>,
    {error, {bad_flags, simple_one_for_one}} = actors_ct:start(World, #{
        id => Id,
        module => actors_flags,
        args => #{flags => #{strategy => simple_one_for_one, intensity => 1, period => 5}}
    }),
    [] = actors_ct:messages(Store, Id).

strategy_pair(World, SupId, Strategy, AId, BId) ->
    {ok, _} = actors_ct:start(World, #{
        id => SupId,
        module => actors_flags,
        args => #{
            flags => #{strategy => Strategy, intensity => 5, period => 60},
            children => [
                {AId, {actors_edge, #{}}},
                {BId, {actors_edge, #{}}}
            ]
        }
    }),
    A = global:whereis_name(AId),
    B = global:whereis_name(BId),
    true = is_pid(A),
    true = is_pid(B),
    {A, B}.

replaced(Old, Id) ->
    case global:whereis_name(Id) of
        Pid when is_pid(Pid), Pid =/= Old ->
            is_process_alive(Pid);
        _ ->
            false
    end.

world(Config) ->
    ?config(world, Config).

store(#{store := Store}) ->
    Store.

inner(#{inner := Inner}) ->
    Inner;
inner(#{store := Store}) ->
    Store.

cursor(#{cursor := Cursor}) ->
    Cursor.

append(Store, Id, Expected, Type, Body) ->
    case sql_stream_store_actors_io:append(Store, Id, Expected, Type, Body) of
        {ok, _} ->
            ok;
        {error, _} = Error ->
            Error
    end.

poison_append(Store, Id) ->
    case sql_stream_store_actors_io:append_any(Store, Id, <<"state">>, #{<<"poison">> => true}) of
        {ok, _} ->
            ok;
        {error, _} = Error ->
            Error
    end.

open_version(Store, SupId, ChildId) ->
    [Message] = [
        M || #stream_message{type = <<"child_opened">>} = M <- actors_ct:messages(Store, SupId),
        maps:get(<<"id_original">>, actors_ct:body(M)) =:= ChildId
    ],
    Message#stream_message.stream_version.

actor_froms(Store, Id) ->
    [
        From || {read_stream_forwards, StreamId, From, Count, _} <- actors_trace:calls(Store),
        StreamId =:= Id, Count =/= 1000
    ].

actor_forwards(Store, Id) ->
    [
        Call || {read_stream_forwards, StreamId, _, Count, _} = Call <- actors_trace:calls(Store),
        StreamId =:= Id, Count =/= 1000
    ].

%% Suspend, then change_code, then resume. Same order as a relup.
%% Only pids the release handler would see.
patch_upgrade() ->
    Extra = sql_stream_store_actors_runtime:library_extra(),
    Updates = [
        Mod
        || {update, Mod, {advanced, Ex}, soft_purge, soft_purge, []} <-
               sql_stream_store_actors_appup:upgrade(),
           Ex =:= Extra
    ],
    Entries = upgrade_entries(),
    Pids = [Pid || {_, Pid, _, _} <- Entries, is_pid(Pid)],
    lists:foreach(fun(Pid) -> ok = sys:suspend(Pid) end, Pids),
    try
        lists:foreach(fun(Mod) ->
            lists:foreach(fun({_, Pid, _, Mods}) ->
                case is_pid(Pid) andalso lists:member(Mod, Mods) of
                    true ->
                        ok = sys:change_code(Pid, Mod, v1, Extra, infinity);
                    false ->
                        ok
                end
            end, Entries)
        end, Updates)
    after
        lists:foreach(fun(Pid) ->
            try sys:resume(Pid) of
                _ ->
                    ok
            catch
                _:_ ->
                    ok
            end
        end, Pids)
    end.

upgrade_entries() ->
    Listed = supervisor:which_children(sql_stream_store_actors_upgrade),
    Reg = whereis(sql_stream_store_actors_upgrade),
    [{Reg, Reg, supervisor, [sql_stream_store_actors_upgrade]} | Listed].

instruction_mod({update, Mod, _, _, _, _}) ->
    Mod;
instruction_mod({load_module, Mod, _, _, _}) ->
    Mod.

src_dir() ->
    Lib = code:lib_dir(sql_stream_store_actors),
    Src = filename:join(Lib, "src"),
    case filelib:is_dir(Src) of
        true ->
            Src;
        false ->
            filename:join([Lib, "..", "..", "..", "..", "apps", "sql_stream_store_actors", "src"])
    end.

appup_path() ->
    Src = filename:join(src_dir(), "sql_stream_store_actors.appup"),
    case filelib:is_file(Src) of
        true ->
            Src;
        false ->
            filename:join([code:lib_dir(sql_stream_store_actors), "ebin", "sql_stream_store_actors.appup"])
    end.

assert_secret_hidden(Config, Id, Module) ->
    World = world(Config),
    Secret = actors_secret:secret(),
    process_flag(trap_exit, true),
    Handler = actors_secret_log,
    ok = logger:add_handler(Handler, actors_secret, #{config => self()}),
    try
        {ok, Pid} = actors_ct:start(World, Id, Module),
        ok = sql_stream_store_actors:command(Pid, {hold, Secret}),
        %% Negative control: the secret is in the live domain. If
        %% masking is removed, `sys:get_status/1` below fails.
        Domain = sql_stream_store_actors:command(Pid, domain),
        true = contains_secret(Domain, Secret),
        Status = sys:get_status(Pid),
        false = contains_secret(Status, Secret),
        true = is_pid(Pid),
        %% Callback error. The shell stops with `command_failed`, which
        %% is a gen_server crash report. `exit(Pid, kill)` is not.
        {error, command_failed} = sql_stream_store_actors:command(Pid, {crash, Secret}),
        Report = wait_crash_report(Pid),
        true = is_crash_report(Report, Pid),
        Text = crash_report_text(Report),
        true = crash_report_text_captured(Text),
        false = contains_secret(Report, Secret),
        false = contains_secret(Text, Secret),
        false = contains_secret(Status, Secret),
        actors_ct:wait_dead(Pid)
    after
        _ = logger:remove_handler(Handler),
        flush_logs(),
        process_flag(trap_exit, false)
    end.

contains_secret(Term, Secret) ->
    Bin = iolist_to_binary(io_lib:format("~0p", [Term])),
    binary:match(Bin, Secret) =/= nomatch.

%% Block until this pid's gen_server terminate report arrives. No
%% timeout: a missing report fails the case on the Common Test
%% timetrap, and an empty capture cannot pass.
wait_crash_report(Pid) ->
    receive
        {actors_secret_log, #{msg := {report, #{label := {gen_server, terminate}, name := Pid} = Report}}} ->
            Report;
        {actors_secret_log, _Other} ->
            wait_crash_report(Pid);
        {'EXIT', _OtherPid, _Reason} ->
            wait_crash_report(Pid)
    end.

is_crash_report(#{label := {gen_server, terminate}, name := Pid, reason := command_failed}, Pid) ->
    true;
is_crash_report(_Report, _Pid) ->
    false.

crash_report_text(Report) ->
    Text = gen_server:format_log(Report, #{
        single_line => false,
        depth => unlimited,
        chars_limit => unlimited
    }),
    unicode:characters_to_binary(Text).

crash_report_text_captured(Text) when is_binary(Text) ->
    binary:match(Text, <<"terminating">>) =/= nomatch andalso
        binary:match(Text, <<"Last message">>) =/= nomatch andalso
        binary:match(Text, <<"Server state">>) =/= nomatch.

flush_logs() ->
    receive
        {actors_secret_log, _} ->
            flush_logs();
        {'EXIT', _, _} ->
            flush_logs()
    after 0 ->
        ok
    end.

assert_domain_gone(Config, Id, Stop) ->
    World = world(Config),
    Secret = actors_secret:secret(),
    process_flag(trap_exit, true),
    {ok, Other} = actors_ct:start(World, <<Id/binary, "-other">>, actors_secret),
    ok = sql_stream_store_actors:command(Other, {hold, Secret}),
    {ok, Pid} = actors_ct:start(World, Id, actors_secret),
    ok = sql_stream_store_actors:command(Pid, {hold, Secret}),
    true = contains_secret(sql_stream_store_actors:command(Pid, domain), Secret),
    undefined = ets:whereis(sql_stream_store_actors_domain),
    false = domain_readable_elsewhere(Pid, Secret),
    Stop(Pid),
    actors_ct:wait_dead(Pid),
    undefined = ets:whereis(sql_stream_store_actors_domain),
    false = domain_readable_elsewhere(Pid, Secret),
    true = is_process_alive(Other),
    false = contains_secret(sys:get_status(Other), Secret),
    0 = sql_stream_store_actors:command(Other, get),
    process_flag(trap_exit, false).

%% A second process must not be able to read actor domain data.
domain_readable_elsewhere(Pid, Secret) ->
    Parent = self(),
    Ref = make_ref(),
    spawn(fun() ->
        Parent ! {Ref, foreign_read(Pid, Secret)}
    end),
    receive
        {Ref, Found} ->
            Found
    end.

%% The live actor heap is not readable from another process. A named
%% domain table would be. The store may keep the held event; that is
%% not the process domain.
foreign_read(Pid, Secret) ->
    case ets:whereis(sql_stream_store_actors_domain) of
        undefined ->
            heap_contains_secret(Pid, Secret);
        _Table ->
            true
    end.

heap_contains_secret(Pid, Secret) ->
    case process_info(Pid, dictionary) of
        undefined ->
            false;
        {dictionary, Dict} ->
            contains_secret(Dict, Secret)
    end.

create_legacy_domain_table() ->
    case ets:info(sql_stream_store_actors_domain) of
        undefined ->
            ok;
        _ ->
            try ets:delete(sql_stream_store_actors_domain) of
                _ ->
                    ok
            catch
                _:_ ->
                    ok
            end
    end,
    undefined = ets:info(sql_stream_store_actors_domain),
    _ = ets:new(sql_stream_store_actors_domain, [named_table, public, set]),
    ok.

index_of_load(Mod, Instructions) ->
    index_of({load_module, Mod, soft_purge, soft_purge, []}, Instructions, 1).

index_of_update(Mod, Instructions) ->
    Extra = sql_stream_store_actors_runtime:library_extra(),
    index_of({update, Mod, {advanced, Extra}, soft_purge, soft_purge, []}, Instructions, 1).

index_of(Item, [Item | _], N) ->
    N;
index_of(Item, [_ | Rest], N) ->
    index_of(Item, Rest, N + 1).

crash_behaviour_handler(Manager) ->
    sys:replace_state(Manager, fun
        ({sql_stream_store_actors_handler, behaviour, _State}) ->
            {sql_stream_store_actors_handler, behaviour, not_a_handler_map};
        (Handlers) when is_list(Handlers) ->
            [crash_handler_entry(Entry) || Entry <- Handlers];
        (Other) ->
            Other
    end),
    ok.

crash_handler_entry({sql_stream_store_actors_handler, behaviour, _State}) ->
    {sql_stream_store_actors_handler, behaviour, not_a_handler_map};
crash_handler_entry(Entry) ->
    Entry.

restore_manager_state(Manager, Saved) ->
    case is_process_alive(Manager) of
        true ->
            sys:replace_state(Manager, fun(_Now) -> Saved end),
            ok;
        false ->
            ok
    end.

wait_legacy_drop_warning() ->
    receive
        {actors_secret_log, Event} ->
            case legacy_drop_warning(Event) of
                true ->
                    Event;
                false ->
                    wait_legacy_drop_warning()
            end
    end.

legacy_drop_warning(#{msg := Msg}) ->
    contains_secret(Msg, <<"sql_stream_store_actors_domain">>);
legacy_drop_warning(_) ->
    false.

peer_paths(OldEbin) ->
    Current = code:lib_dir(sql_stream_store_actors),
    TestDir = filename:dirname(code:which(actors_edge)),
    Rest = [
        Path
        || Path <- code:get_path(),
           Path =/= Current,
           filename:basename(Path) =/= "sql_stream_store_actors"
    ],
    [OldEbin, TestDir | Rest].

compile_actors_tag(Tag, Dest) ->
    Root = git_root(filename:dirname(src_dir())),
    ok = filelib:ensure_dir(filename:join(Dest, "x")),
    Cmd = lists:flatten(io_lib:format(
        "git -C ~s archive ~s apps/sql_stream_store_actors/src | tar -x -C ~s --strip-components=3",
        [Root, Tag, Dest]
    )),
    "" = os:cmd(Cmd ++ "; echo -n"),
    Files = filelib:wildcard(filename:join(Dest, "*.erl")),
    true = Files =/= [],
    lists:foreach(fun(File) ->
        {ok, _} = compile:file(File, [
            {outdir, Dest},
            {i, filename:join(code:lib_dir(sql_stream_store_common), "include")},
            debug_info
        ])
    end, Files),
    AppSrc = hd(filelib:wildcard(filename:join([Dest, "**", "sql_stream_store_actors.app.src"]))),
    {ok, [{application, sql_stream_store_actors, Props}]} = file:consult(AppSrc),
    App = {application, sql_stream_store_actors, Props},
    ok = file:write_file(
        filename:join(Dest, "sql_stream_store_actors.app"),
        io_lib:format("~p.~n", [App])
    ),
    ok.

peer_utc_now() ->
    erlang:system_time(microsecond).

git_root(Dir) ->
    case filelib:is_dir(filename:join(Dir, ".git")) orelse filelib:is_file(filename:join(Dir, ".git")) of
        true ->
            Dir;
        false ->
            Parent = filename:dirname(Dir),
            case Parent =:= Dir of
                true ->
                    error(no_git_root);
                false ->
                    git_root(Parent)
            end
    end.

start_local_world() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_in_memory),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    {ok, Pid} = sql_stream_store_in_memory_store:start(#{
        get_utc_now => fun peer_utc_now/0
    }),
    Store = sql_stream_store:store(sql_stream_store_in_memory_store, Pid),
    {ok, Cursor} = sql_stream_store_actors_cursor_memory:start_link(),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    #{store => Store, cursor => Cursor}.

start_peer_actor(Peer, #{store := Store, cursor := Cursor}) ->
    {ok, Pid} = peer:call(Peer, sql_stream_store_actors, start_link, [#{
        store => Store,
        cursor => Cursor,
        id => <<"relup-1.2.5">>,
        module => actors_edge,
        register => none
    }]),
    Pid.

apply_upgrade_on(Peer, NewLib) ->
    Ebin = filename:join(NewLib, "ebin"),
    true = peer:call(Peer, code, add_patha, [Ebin]),
    lists:foreach(fun(Instruction) ->
        apply_instruction(Peer, Instruction)
    end, sql_stream_store_actors_appup:upgrade()),
    ok.

apply_instruction(Peer, {load_module, Mod, _, _, _}) ->
    %% A second load needs the previous old code gone. Processes have
    %% already been changed onto the current version.
    _ = peer:call(Peer, code, soft_purge, [Mod]),
    case peer:call(Peer, code, load_file, [Mod]) of
        {module, Mod} ->
            ok;
        {error, not_purged} ->
            true = peer:call(Peer, code, purge, [Mod]),
            {module, Mod} = peer:call(Peer, code, load_file, [Mod]),
            ok
    end;
apply_instruction(Peer, {update, Mod, {advanced, Extra}, _, _, _}) ->
    %% A real relup loads the module before change_code. Without that,
    %% the process keeps the old callback. 1.2.5 unwraps `{domain, _}`,
    %% so a missed handler reload is invisible there. 1.2.0 does not.
    _ = peer:call(Peer, code, soft_purge, [Mod]),
    case peer:call(Peer, code, load_file, [Mod]) of
        {module, Mod} ->
            ok;
        {error, not_purged} ->
            true = peer:call(Peer, code, purge, [Mod]),
            {module, Mod} = peer:call(Peer, code, load_file, [Mod]),
            ok
    end,
    Pids = peer:call(Peer, erlang, processes, []),
    lists:foreach(fun(Pid) ->
        case peer:call(Peer, erlang, check_process_code, [Pid, Mod]) of
            true ->
                ok = peer:call(Peer, sys, suspend, [Pid]),
                ok = peer:call(Peer, sys, change_code, [Pid, Mod, v1, Extra]),
                ok = peer:call(Peer, sys, resume, [Pid]);
            false ->
                ok
        end
    end, Pids).

%% Three events in one commit. Order is the state. A reversed notify
%% would leave the live process different from a restart.
live_commit_order_matches_replay(Config) ->
    order_roundtrip(world(Config), <<"order-page">>, 256, [<<"a">>, <<"b">>, <<"c">>]).

%% page_size 2, three events, so the commit crosses a page.
live_commit_across_page_matches_replay(Config) ->
    order_roundtrip(world(Config), <<"order-split">>, 2, [<<"a">>, <<"b">>, <<"c">>]).

live_and_replay_agree_for_page_sizes(Config) ->
    World = world(Config),
    lists:foreach(fun(Page) ->
        Id = iolist_to_binary(io_lib:format("order-size-~b", [Page])),
        order_roundtrip(World, Id, Page, [<<"a">>, <<"b">>, <<"c">>, <<"d">>])
    end, [1, 2, 7, 256]).

order_roundtrip(World, Id, Page, Tokens) ->
    Opts = #{id => Id, module => actors_order, register => none, page_size => Page},
    {ok, Pid} = actors_ct:start(World, Opts),
    ok = sql_stream_store_actors:command(Pid, {push, Tokens}),
    Live = sql_stream_store_actors:fold(Pid),
    Tokens = Live,
    ok = sql_stream_store_actors:close(Pid),
    {ok, Pid2} = actors_ct:start(World, Opts#{reopen => true}),
    Live = sql_stream_store_actors:fold(Pid2),
    ok = sql_stream_store_actors:close(Pid2).

relup_downgrade_to_1_2_5_keeps_actor(Config) ->
    case code:ensure_loaded(sql_stream_store_in_memory_store) of
        {module, sql_stream_store_in_memory_store} ->
            relup_downgrade(Config);
        {error, _} ->
            {skip, "relup peer needs the in-memory store"}
    end.

relup_downgrade(Config) ->
    Priv = ?config(priv_dir, Config),
    Old = filename:join(Priv, "actors-downgrade-1.2.5"),
    ok = compile_actors_tag("v1.2.5", Old),
    Paths = peer_paths(Old),
    {ok, Peer, _Node} = peer:start_link(#{
        connection => standard_io,
        args => lists:append([["-pa", Path] || Path <- Paths])
    }),
    try
        World = peer:call(Peer, ?MODULE, start_local_world, []),
        Pid = start_peer_actor(Peer, World),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 2}]),
        ok = apply_upgrade_on(Peer, code:lib_dir(sql_stream_store_actors)),
        2 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 3}]),
        5 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = apply_downgrade_on(Peer, Old),
        true = peer:call(Peer, erlang, is_process_alive, [Pid]),
        5 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        6 = peer:call(Peer, sql_stream_store_actors, fold, [Pid])
    after
        peer:stop(Peer)
    end.

apply_downgrade_on(Peer, OldEbin) ->
    true = peer:call(Peer, code, add_patha, [OldEbin]),
    lists:foreach(fun(Instruction) ->
        apply_instruction(Peer, Instruction)
    end, sql_stream_store_actors_appup:downgrade()),
    ok.

relup_from_1_2_0_keeps_active_actor(Config) ->
    relup_keep_actor(Config, "v1.2.0", "actors-1.2.0").

relup_downgrade_to_1_2_0_keeps_actor(Config) ->
    relup_downgrade_tag(Config, "v1.2.0", "actors-downgrade-1.2.0").

relup_upgrade_window_from_1_2_5_keeps_command(Config) ->
    relup_upgrade_window(Config, "v1.2.5", "actors-window-up-1.2.5").

relup_upgrade_window_from_1_2_0_keeps_command(Config) ->
    relup_upgrade_window(Config, "v1.2.0", "actors-window-up-1.2.0").

relup_downgrade_window_to_1_2_5_keeps_command(Config) ->
    relup_downgrade_window(Config, "v1.2.5", "actors-window-down-1.2.5").

relup_downgrade_window_to_1_2_0_keeps_command(Config) ->
    relup_downgrade_window(Config, "v1.2.0", "actors-window-down-1.2.0").

relup_keep_actor(Config, Tag, Dir) ->
    case code:ensure_loaded(sql_stream_store_in_memory_store) of
        {module, sql_stream_store_in_memory_store} ->
            relup_keep_actor_peer(Config, Tag, Dir);
        {error, _} ->
            {skip, "relup peer needs the in-memory store"}
    end.

relup_keep_actor_peer(Config, Tag, Dir) ->
    Priv = ?config(priv_dir, Config),
    Old = filename:join(Priv, Dir),
    ok = compile_actors_tag(Tag, Old),
    Paths = peer_paths(Old),
    {ok, Peer, _Node} = peer:start_link(#{
        connection => standard_io,
        args => lists:append([["-pa", Path] || Path <- Paths])
    }),
    try
        World = peer:call(Peer, ?MODULE, start_local_world, []),
        Pid = start_peer_actor(Peer, World),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 3}]),
        3 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = apply_upgrade_on(Peer, code:lib_dir(sql_stream_store_actors)),
        true = peer:call(Peer, erlang, is_process_alive, [Pid]),
        3 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        4 = peer:call(Peer, sql_stream_store_actors, fold, [Pid])
    after
        peer:stop(Peer)
    end.

relup_downgrade_tag(Config, Tag, Dir) ->
    case code:ensure_loaded(sql_stream_store_in_memory_store) of
        {module, sql_stream_store_in_memory_store} ->
            relup_downgrade_peer(Config, Tag, Dir);
        {error, _} ->
            {skip, "relup peer needs the in-memory store"}
    end.

relup_downgrade_peer(Config, Tag, Dir) ->
    Priv = ?config(priv_dir, Config),
    Old = filename:join(Priv, Dir),
    ok = compile_actors_tag(Tag, Old),
    Paths = peer_paths(Old),
    {ok, Peer, _Node} = peer:start_link(#{
        connection => standard_io,
        args => lists:append([["-pa", Path] || Path <- Paths])
    }),
    try
        World = peer:call(Peer, ?MODULE, start_local_world, []),
        Pid = start_peer_actor(Peer, World),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 2}]),
        ok = apply_upgrade_on(Peer, code:lib_dir(sql_stream_store_actors)),
        2 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = apply_downgrade_on(Peer, Old),
        true = peer:call(Peer, erlang, is_process_alive, [Pid]),
        2 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        3 = peer:call(Peer, sql_stream_store_actors, fold, [Pid])
    after
        peer:stop(Peer)
    end.

%% Load only the first io/runtime step. A live command in that window
%% must not hit undef.
relup_upgrade_window(Config, Tag, Dir) ->
    case code:ensure_loaded(sql_stream_store_in_memory_store) of
        {module, sql_stream_store_in_memory_store} ->
            relup_upgrade_window_peer(Config, Tag, Dir);
        {error, _} ->
            {skip, "relup peer needs the in-memory store"}
    end.

relup_upgrade_window_peer(Config, Tag, Dir) ->
    Priv = ?config(priv_dir, Config),
    Old = filename:join(Priv, Dir),
    ok = compile_actors_tag(Tag, Old),
    Paths = peer_paths(Old),
    {ok, Peer, _Node} = peer:start_link(#{
        connection => standard_io,
        args => lists:append([["-pa", Path] || Path <- Paths])
    }),
    try
        World = peer:call(Peer, ?MODULE, start_local_world, []),
        Pid = start_peer_actor(Peer, World),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 2}]),
        true = peer:call(Peer, code, add_patha, [filename:join(code:lib_dir(sql_stream_store_actors), "ebin")]),
        ok = apply_instruction(Peer, hd(sql_stream_store_actors_appup:upgrade())),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        3 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = apply_upgrade_on(Peer, code:lib_dir(sql_stream_store_actors)),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        4 = peer:call(Peer, sql_stream_store_actors, fold, [Pid])
    after
        peer:stop(Peer)
    end.

relup_downgrade_window(Config, Tag, Dir) ->
    case code:ensure_loaded(sql_stream_store_in_memory_store) of
        {module, sql_stream_store_in_memory_store} ->
            relup_downgrade_window_peer(Config, Tag, Dir);
        {error, _} ->
            {skip, "relup peer needs the in-memory store"}
    end.

relup_downgrade_window_peer(Config, Tag, Dir) ->
    Priv = ?config(priv_dir, Config),
    Old = filename:join(Priv, Dir),
    ok = compile_actors_tag(Tag, Old),
    Paths = peer_paths(Old),
    {ok, Peer, _Node} = peer:start_link(#{
        connection => standard_io,
        args => lists:append([["-pa", Path] || Path <- Paths])
    }),
    try
        World = peer:call(Peer, ?MODULE, start_local_world, []),
        Pid = start_peer_actor(Peer, World),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 2}]),
        ok = apply_upgrade_on(Peer, code:lib_dir(sql_stream_store_actors)),
        true = peer:call(Peer, code, add_patha, [Old]),
        ok = apply_until_first_load(Peer, sql_stream_store_actors_appup:downgrade()),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        3 = peer:call(Peer, sql_stream_store_actors, fold, [Pid]),
        ok = apply_downgrade_on(Peer, Old),
        ok = peer:call(Peer, sql_stream_store_actors, command, [Pid, {add, 1}]),
        4 = peer:call(Peer, sql_stream_store_actors, fold, [Pid])
    after
        peer:stop(Peer)
    end.

apply_until_first_load(_Peer, []) ->
    error(no_load_module);
apply_until_first_load(Peer, [{load_module, _, _, _, _} = Instruction | _]) ->
    apply_instruction(Peer, Instruction);
apply_until_first_load(Peer, [Instruction | Rest]) ->
    ok = apply_instruction(Peer, Instruction),
    apply_until_first_load(Peer, Rest).

%% More events than several default pages. Restart must land on the
%% same fold as a stream that never crossed a page.
replay_across_pages_keeps_state(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"replay-pages">>,
    ok = fill_n(Store, Id, 600),
    {ok, Pid} = actors_ct:start(World, #{id => Id, module => actors_edge, register => none}),
    600 = sql_stream_store_actors:fold(Pid),
    ok = sql_stream_store_actors:close(Pid).

replay_page_boundaries(Config) ->
    World = world(Config),
    Store = store(World),
    lists:foreach(fun(Count) ->
        Id = iolist_to_binary(io_lib:format("replay-~b", [Count])),
        ok = fill_n(Store, Id, Count),
        {ok, Pid} = actors_ct:start(World, #{id => Id, module => actors_edge, register => none}),
        Count = sql_stream_store_actors:fold(Pid),
        ok = sql_stream_store_actors:close(Pid)
    end, [0, 256, 257]).

replay_page_size_one(Config) ->
    World = world(Config),
    Store = store(World),
    Id = <<"replay-one">>,
    ok = fill_n(Store, Id, 5),
    {ok, Pid} = actors_ct:start(World, #{
        id => Id, module => actors_edge, register => none, page_size => 1
    }),
    5 = sql_stream_store_actors:fold(Pid),
    ok = sql_stream_store_actors:close(Pid).

page_size_option_overrides_env(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    ok = application:set_env(sql_stream_store_actors, page_size, 2),
    try
        Id = <<"page-override">>,
        ok = fill_n(inner(World), Id, 8),
        {ok, Pid} = actors_ct:start(World, #{
            id => Id, module => actors_edge, register => none, page_size => 7
        }),
        8 = sql_stream_store_actors:fold(Pid),
        Counts = [Count || {read_stream_forwards, Stream, _, Count, _} <- actors_trace:calls(Store),
                           Stream =:= Id],
        true = Counts =/= [],
        true = lists:all(fun(Count) -> Count =:= 7 end, Counts),
        ok = sql_stream_store_actors:close(Pid),
        Id2 = <<"page-env">>,
        ok = fill_n(inner(World), Id2, 5),
        Before = length(actors_trace:calls(Store)),
        {ok, Pid2} = actors_ct:start(World, #{id => Id2, module => actors_edge, register => none}),
        Counts2 = [Count || {read_stream_forwards, Stream, _, Count, _} <-
                                lists:nthtail(Before, actors_trace:calls(Store)),
                            Stream =:= Id2],
        true = lists:all(fun(Count) -> Count =:= 2 end, Counts2),
        ok = sql_stream_store_actors:close(Pid2)
    after
        application:unset_env(sql_stream_store_actors, page_size)
    end.

bad_page_size_rejected_without_value(Config) ->
    World = world(Config),
    lists:foreach(fun(Bad) ->
        {error, Reason} = actors_ct:start(World, #{
            id => <<"bad-page">>, module => actors_edge, register => none, page_size => Bad
        }),
        {bad_page_size, page_size} = Reason,
        false = contains_value(Reason, Bad)
    end, [0, 10001, -1, not_an_integer]),
    ok = application:set_env(sql_stream_store_actors, page_size, 0),
    try
        {error, {bad_page_size, page_size}} = actors_ct:start(World, #{
            id => <<"bad-env-page">>, module => actors_edge, register => none
        })
    after
        application:unset_env(sql_stream_store_actors, page_size)
    end.

write_during_replay_is_wrong_expected_version(Config) ->
    World = actors_ct:trace(world(Config)),
    Store = store(World),
    Id = <<"replay-race">>,
    ok = fill_n(inner(World), Id, 4),
    ok = actors_trace:append_on_forward(Store, Id),
    {error, wrong_expected_version} = actors_ct:start(World, #{
        id => Id, module => actors_edge, register => none, page_size => 2
    }),
    undefined = global:whereis_name(Id).

%% Peak growth while restarting a longer stream stays close to the
%% shorter restart. Holding the whole stream would grow with length.
replay_peak_memory_does_not_follow_length(Config) ->
    World = world(Config),
    Store = store(World),
    Short = peak_restart(World, Store, <<"mem-short">>, 400),
    Long = peak_restart(World, Store, <<"mem-long">>, 1600),
    true = Long < (Short * 3) + (4 * 1024 * 1024).

peak_restart(World, Store, Id, Count) ->
    ok = fill_n(Store, Id, Count),
    erlang:garbage_collect(),
    Before = erlang:memory(total),
    Parent = self(),
    Sampler = spawn(fun() -> sample_peak(Parent, Before) end),
    {ok, Pid} = actors_ct:start(World, #{
        id => Id, module => actors_edge, register => none, page_size => 16
    }),
    Count = sql_stream_store_actors:fold(Pid),
    Sampler ! {stop, self()},
    Peak = receive
        {peak, N} -> N
    after 5000 ->
        ct:fail(peak_sample_timeout)
    end,
    ok = sql_stream_store_actors:close(Pid),
    max(0, Peak - Before).

sample_peak(Parent, Peak) ->
    Now = erlang:memory(total),
    Peak1 = max(Peak, Now),
    receive
        {stop, From} ->
            From ! {peak, Peak1}
    after 2 ->
        sample_peak(Parent, Peak1)
    end.

fill_n(_Store, _Id, 0) ->
    ok;
fill_n(Store, Id, Count) ->
    fill_n(Store, Id, 1, Count, ?EXPECTED_VERSION_NO_STREAM).

fill_n(_Store, _Id, _Next, 0, _Expected) ->
    ok;
fill_n(Store, Id, Next, Left, Expected) ->
    Batch = min(Left, 100),
    Events = [{<<"n">>, #{<<"n">> => Next + I - 1}} || I <- lists:seq(1, Batch)],
    case sql_stream_store_actors_io:append_many(Store, Id, Expected, Events) of
        {ok, #append_result{current_version = Version}} ->
            fill_n(Store, Id, Next + Batch, Left - Batch, Version);
        {error, Reason} ->
            error({fill, Reason})
    end.

contains_value(Term, Value) ->
    Text = lists:flatten(io_lib:format("~p", [Term])),
    Shown = lists:flatten(io_lib:format("~p", [Value])),
    string:find(Text, Shown) =/= nomatch.

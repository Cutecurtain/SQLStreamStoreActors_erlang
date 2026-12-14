%%%-------------------------------------------------------------------
%% @doc Connected clients, typing, and the room actor.
%%
%% The actor is the history. This process is who is here and who is
%% typing. Killing the actor does not drop the sockets. The next start
%% folds the stream and tells the clients. Typing is cleared. It was
%% never written.
%% @end
%%%-------------------------------------------------------------------

-module(chat_hub).

-export([
    start_link/2,
    start_link/3,
    port/1,
    join/2,
    say/2,
    typing/1,
    idle/1,
    leave/1,
    crash/1,
    status/1,
    stop/1
]).

-export([
    init/1,
    handle_call/3,
    handle_cast/2,
    handle_info/2,
    terminate/2,
    code_change/3
]).

-spec start_link(sql_stream_store:store(), term()) -> {ok, pid()} | {error, term()}.
start_link(Store, Cursor) ->
    start_link(Store, Cursor, #{}).

-spec start_link(sql_stream_store:store(), term(), map()) -> {ok, pid()} | {error, term()}.
start_link(Store, Cursor, Opts) when is_map(Opts) ->
    gen_server:start_link(?MODULE, Opts#{store => Store, cursor => Cursor}, []).

port(Pid) ->
    gen_server:call(Pid, port, infinity).

join(Pid, Name) ->
    gen_server:call(Pid, {join, self(), Name}, infinity).

say(Pid, Text) ->
    gen_server:call(Pid, {say, self(), Text}, infinity).

typing(Pid) ->
    gen_server:cast(Pid, {typing, self()}).

idle(Pid) ->
    gen_server:cast(Pid, {idle, self()}).

leave(Pid) ->
    gen_server:cast(Pid, {leave, self()}).

crash(Pid) ->
    gen_server:call(Pid, crash, infinity).

status(Pid) ->
    gen_server:call(Pid, status, infinity).

stop(Pid) ->
    gen_server:call(Pid, stop, infinity).

init(Opts) ->
    process_flag(trap_exit, true),
    Port = maps:get(port, Opts, 4077),
    Id = maps:get(id, Opts, <<"lobby">>),
    ListenOpts = [binary, {packet, 4}, {active, false}, {reuseaddr, true}, {ip, {127, 0, 0, 1}}],
    case gen_tcp:listen(Port, ListenOpts) of
        {ok, Listen} ->
            State0 = #{
                store => maps:get(store, Opts),
                cursor => maps:get(cursor, Opts),
                id => Id,
                listen => Listen,
                quiet => maps:get(quiet, Opts, false),
                clients => #{},
                mons => #{},
                typing => #{},
                room => undefined,
                accept => undefined
            },
            case start_room(State0) of
                {ok, Room} ->
                    Hub = self(),
                    Accept = spawn_link(fun() -> chat_conn:accept(Listen, Hub) end),
                    {ok, State0#{room => Room, accept => Accept}};
                {error, Reason} ->
                    _ = gen_tcp:close(Listen),
                    {stop, Reason}
            end;
        {error, eaddrinuse} ->
            {stop, {port_in_use, Port}};
        {error, Reason} ->
            {stop, Reason}
    end.

handle_call(port, _From, #{listen := Listen} = State) ->
    {ok, Port} = inet:port(Listen),
    {reply, Port, State};
handle_call({join, Conn, Name0}, _From, State) ->
    handle_join(Conn, Name0, State);
handle_call({say, Conn, Text}, _From, State) ->
    handle_say(Conn, Text, State);
handle_call(crash, _From, State) ->
    case restart(State, crash) of
        {ok, State1, History, Version} ->
            {reply, {ok, History, Version}, State1};
        {error, Reason, State1} ->
            {reply, {error, Reason}, State1}
    end;
handle_call(status, _From, State) ->
    {reply, status_of(State), State};
handle_call(stop, _From, State) ->
    {stop, normal, ok, State};
handle_call(_Request, _From, State) ->
    {reply, {error, bad_request}, State}.

handle_cast({typing, Conn}, State) ->
    {noreply, note_typing(Conn, State)};
handle_cast({idle, Conn}, State) ->
    {noreply, note_idle(Conn, State)};
handle_cast({leave, Conn}, State) ->
    {noreply, drop(Conn, State)};
handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({'EXIT', Pid, Reason}, #{room := Pid} = State) ->
    log(State, "room died (~p). folding the stream~n", [Reason]),
    case restart(State#{room => undefined}, Reason) of
        {ok, State1, _History, _Version} ->
            {noreply, State1};
        {error, Restart, State1} ->
            log(State1, "fold failed: ~p~n", [Restart]),
            {noreply, State1}
    end;
handle_info({'EXIT', Pid, _Reason}, #{accept := Pid} = State) ->
    {noreply, State};
handle_info({'DOWN', _Ref, process, Pid, _Reason}, State) ->
    {noreply, drop(Pid, State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    close_listen(State),
    _ = kill_room(State),
    ok.

code_change(_Old, State, _Extra) ->
    {ok, State}.

handle_join(Conn, Name0, State) ->
    case valid_name(Name0) of
        {error, _} = Error ->
            {reply, Error, State};
        {ok, Name} ->
            case taken(Name, State) of
                true ->
                    {reply, {error, taken}, State};
                false ->
                    Mon = monitor(process, Conn),
                    Clients = maps:put(Conn, Name, maps:get(clients, State)),
                    Mons = maps:put(Conn, Mon, maps:get(mons, State)),
                    History = read_history(State),
                    Present = [N || {Pid, N} <- maps:to_list(Clients), Pid =/= Conn],
                    Typing = maps:keys(maps:get(typing, State)),
                    Welcome = {welcome, wire(History), lists:sort(Present), lists:sort(Typing)},
                    broadcast({joined, Name}, Clients, Conn),
                    log(State, "joined ~ts~n", [Name]),
                    {reply, {ok, Welcome}, State#{clients => Clients, mons => Mons}}
            end
    end.

handle_say(Conn, Text0, #{room := Room} = State) when is_pid(Room) ->
    case maps:find(Conn, maps:get(clients, State)) of
        error ->
            {reply, {error, not_joined}, State};
        {ok, Name} ->
            case valid_text(Text0) of
                empty ->
                    {reply, ok, State};
                {error, _} = Error ->
                    {reply, Error, State};
                {ok, Text} ->
                    case sql_stream_store_actors:command(Room, {say, Name, Text}) of
                        ok ->
                            State1 = clear_typing(Name, Conn, State),
                            broadcast({said, Name, Text}, maps:get(clients, State1), none),
                            log(State1, "[~ts] ~ts~n", [Name, Text]),
                            {reply, ok, State1};
                        {error, Reason} ->
                            {reply, {error, Reason}, State}
                    end
            end
    end;
handle_say(_Conn, _Text, State) ->
    {reply, {error, restarting}, State}.

note_typing(Conn, State) ->
    case maps:find(Conn, maps:get(clients, State)) of
        error ->
            State;
        {ok, Name} ->
            Typing = maps:get(typing, State),
            case maps:is_key(Name, Typing) of
                true ->
                    State;
                false ->
                    broadcast({typing, Name}, maps:get(clients, State), Conn),
                    log(State, "~ts is typing~n", [Name]),
                    State#{typing => Typing#{Name => true}}
            end
    end.

note_idle(Conn, State) ->
    case maps:find(Conn, maps:get(clients, State)) of
        error ->
            State;
        {ok, Name} ->
            clear_typing(Name, Conn, State)
    end.

clear_typing(Name, Except, State) ->
    Typing = maps:get(typing, State),
    case maps:is_key(Name, Typing) of
        false ->
            State;
        true ->
            broadcast({idle, Name}, maps:get(clients, State), Except),
            State#{typing => maps:remove(Name, Typing)}
    end.

drop(Conn, State) ->
    Mons = case maps:take(Conn, maps:get(mons, State)) of
        error ->
            maps:get(mons, State);
        {Ref, Rest} ->
            demonitor(Ref, [flush]),
            Rest
    end,
    case maps:take(Conn, maps:get(clients, State)) of
        error ->
            State#{mons => Mons};
        {Name, Clients} ->
            State1 = State#{clients => Clients, mons => Mons},
            State2 = clear_typing(Name, Conn, State1),
            broadcast({left, Name}, maps:get(clients, State2), none),
            log(State2, "left ~ts~n", [Name]),
            State2
    end.

restart(State, Why) ->
    State1 = kill_room(State),
    case start_room(State1) of
        {ok, Room} ->
            History = sql_stream_store_actors:command(Room, history),
            Version = sql_stream_store_actors:version(Room),
            true = is_list(History),
            broadcast({rebuilt, wire(History)}, maps:get(clients, State1), none),
            State2 = State1#{room => Room, typing => #{}},
            %% `crash` prints this itself. An unexpected death does not.
            case Why of
                crash ->
                    ok;
                _ ->
                    log(State2, "folded ~b message(s) after ~p. stream version ~b~n", [
                        length(History), Why, Version
                    ])
            end,
            {ok, State2, History, Version};
        {error, Reason} ->
            {error, Reason, State1#{room => undefined}}
    end.

start_room(State) ->
    start_room(State, 40).

start_room(_State, 0) ->
    {error, name_taken};
start_room(#{store := Store, cursor := Cursor, id := Id} = State, Left) ->
    case sql_stream_store_actors:start_link(#{
        store => Store,
        cursor => Cursor,
        id => Id,
        module => chat_room
    }) of
        {ok, Pid} ->
            {ok, Pid};
        {already_started, Pid} ->
            retry_name(Pid, State, Left);
        {error, {already_started, Pid}} ->
            retry_name(Pid, State, Left);
        {error, Reason} ->
            {error, Reason}
    end.

retry_name(Pid, State, Left) ->
    case is_process_alive(Pid) of
        true ->
            {error, {already_started, Pid}};
        false ->
            _ = global:unregister_name(maps:get(id, State)),
            timer:sleep(50),
            start_room(State, Left - 1)
    end.

kill_room(#{room := Pid, id := Id} = State) when is_pid(Pid) ->
    unlink(Pid),
    Mon = monitor(process, Pid),
    exit(Pid, kill),
    receive
        {'DOWN', Mon, process, Pid, _} ->
            ok
    after 5000 ->
        ok
    end,
    flush_exit(Pid),
    wait_free(Id, 40),
    State#{room => undefined};
kill_room(State) ->
    State.

flush_exit(Pid) ->
    receive
        {'EXIT', Pid, _} ->
            ok
    after 0 ->
        ok
    end.

wait_free(_Id, 0) ->
    ok;
wait_free(Id, Left) ->
    case global:whereis_name(Id) of
        undefined ->
            ok;
        Pid ->
            case is_process_alive(Pid) of
                false ->
                    _ = global:unregister_name(Id);
                true ->
                    ok
            end,
            timer:sleep(25),
            wait_free(Id, Left - 1)
    end.

read_history(#{room := Room}) when is_pid(Room) ->
    case sql_stream_store_actors:command(Room, history) of
        History when is_list(History) ->
            History;
        Other ->
            error({history, Other})
    end;
read_history(_) ->
    [].

status_of(State) ->
    History = read_history(State),
    Version = case maps:get(room, State) of
        Pid when is_pid(Pid) ->
            sql_stream_store_actors:version(Pid);
        _ ->
            undefined
    end,
    #{
        history => History,
        version => Version,
        who => lists:sort(maps:values(maps:get(clients, State))),
        typing => lists:sort(maps:keys(maps:get(typing, State)))
    }.

wire(History) ->
    [{msg, From, Text} || {From, Text} <- History].

broadcast(Term, Clients, Except) ->
    maps:foreach(fun(Pid, _Name) ->
        case Pid of
            Except ->
                ok;
            _ ->
                Pid ! {send, Term}
        end
    end, Clients).

close_listen(#{listen := Listen}) ->
    _ = gen_tcp:close(Listen),
    ok;
close_listen(_) ->
    ok.

taken(Name, State) ->
    lists:member(Name, maps:values(maps:get(clients, State))).

valid_name(Name) when is_binary(Name) ->
    case string:trim(Name) of
        <<>> ->
            {error, bad_name};
        Trimmed when is_binary(Trimmed) ->
            case clean(Trimmed, 200) of
                ok ->
                    {ok, Trimmed};
                error ->
                    {error, bad_name}
            end;
        _ ->
            {error, bad_name}
    end;
valid_name(_) ->
    {error, bad_name}.

valid_text(Text) when is_binary(Text) ->
    case string:trim(Text) of
        <<>> ->
            empty;
        Trimmed when is_binary(Trimmed) ->
            case clean(Trimmed, 4000) of
                ok ->
                    {ok, Trimmed};
                error ->
                    {error, bad_text}
            end;
        _ ->
            {error, bad_text}
    end;
valid_text(_) ->
    {error, bad_text}.

clean(Bin, Max) ->
    case byte_size(Bin) =< Max andalso utf8(Bin) andalso no_controls(Bin) of
        true ->
            ok;
        false ->
            error
    end.

utf8(Bin) ->
    unicode:characters_to_binary(Bin, utf8, utf8) =:= Bin.

no_controls(<<>>) ->
    true;
no_controls(<<C, _/binary>>) when C < 32; C =:= 127 ->
    false;
no_controls(<<_, Rest/binary>>) ->
    no_controls(Rest).

log(#{quiet := true}, _Fmt, _Args) ->
    ok;
log(_State, Fmt, Args) ->
    io:format("~n" ++ Fmt, Args).

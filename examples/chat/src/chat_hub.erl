%%%-------------------------------------------------------------------
%% @doc Connected clients and who is typing.
%%
%% This process is who is here and who is typing right now. The lobby
%% supervisor owns the room. Join, leave, typing, idle, and said are
%% facts on that room. Killing the room does not drop the sockets. The
%% tree starts the room again. This process records idle for anyone
%% who was typing, then tells the clients. A new socket reads that
%% history back.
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
                lobby => undefined,
                room => undefined,
                accept => undefined
            },
            case start_lobby(State0) of
                {ok, State1} ->
                    Hub = self(),
                    Accept = spawn_link(fun() -> chat_conn:accept(Listen, Hub) end),
                    {ok, State1#{accept => Accept}};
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
    case crash_room(State) of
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

%% The room is not linked here. A lobby exit must not start another
%% lobby or another room. Sockets stay. Say returns restarting.
handle_info({'EXIT', Pid, Reason}, #{lobby := Pid} = State) ->
    log(State, "lobby exited (~p)~n", [Reason]),
    {noreply, State#{lobby => undefined, room => undefined}};
handle_info({'EXIT', Pid, _Reason}, #{accept := Pid} = State) ->
    {noreply, State};
handle_info({'DOWN', _Ref, process, Pid, _Reason}, State) ->
    {noreply, drop(Pid, State)};
handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, State) ->
    close_listen(State),
    record_gone(State),
    stop_lobby(maps:get(lobby, State, undefined)),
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
                    case command_room(State, {join, Name}) of
                        ok ->
                            Mon = monitor(process, Conn),
                            Clients = maps:put(Conn, Name, maps:get(clients, State)),
                            Mons = maps:put(Conn, Mon, maps:get(mons, State)),
                            History = read_history(State),
                            Present = [N || {Pid, N} <- maps:to_list(Clients), Pid =/= Conn],
                            Typing = maps:keys(maps:get(typing, State)),
                            Welcome = {welcome, wire(History), lists:sort(Present), lists:sort(Typing)},
                            broadcast({joined, Name}, Clients, Conn),
                            log(State, "joined ~ts~n", [Name]),
                            {reply, {ok, Welcome}, State#{clients => Clients, mons => Mons}};
                        {error, Reason} ->
                            {reply, {error, Reason}, State}
                    end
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
                    case command_room(State, {typing, Name}) of
                        ok ->
                            broadcast({typing, Name}, maps:get(clients, State), Conn),
                            log(State, "~ts is typing~n", [Name]),
                            State#{typing => Typing#{Name => true}};
                        {error, _Reason} ->
                            State
                    end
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
    case write_idle(Name, State) of
        false ->
            State;
        true ->
            broadcast({idle, Name}, maps:get(clients, State), Except),
            State#{typing => maps:remove(Name, maps:get(typing, State))}
    end.

%% Crash tells the clients with `rebuilt`, so it records the stop
%% without a second live `idle`.
stop_typing(State) ->
    Names = maps:keys(maps:get(typing, State)),
    lists:foreach(fun(Name) -> write_idle(Name, State) end, Names),
    State#{typing => #{}}.

write_idle(Name, State) ->
    Typing = maps:get(typing, State),
    case maps:is_key(Name, Typing) of
        false ->
            false;
        true ->
            case command_room(State, {idle, Name}) of
                ok ->
                    true;
                {error, _Reason} ->
                    false
            end
    end.

record_gone(State) ->
    Names = maps:values(maps:get(clients, State)),
    lists:foldl(fun(Name, Acc) ->
        Acc1 = clear_typing(Name, none, Acc),
        _ = command_room(Acc1, {leave, Name}),
        Acc1
    end, State, Names),
    ok.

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
            _ = command_room(State2, {leave, Name}),
            broadcast({left, Name}, maps:get(clients, State2), none),
            log(State2, "left ~ts~n", [Name]),
            State2
    end.

%% Kill the room, not the lobby. The tree restarts that child. Wait for
%% the new name. Do not start another room.
crash_room(#{room := Room, id := Id} = State) when is_pid(Room) ->
    State1 = stop_typing(State),
    ChildId = child_id(Id),
    unregister_child(ChildId, Room),
    Mon = monitor(process, Room),
    exit(Room, kill),
    receive
        {'DOWN', Mon, process, Room, _} ->
            ok
    after 5000 ->
        demonitor(Mon, [flush]),
        ok
    end,
    %% 100 tries of 50 ms. A claim append outlasts a short name wait.
    case wait_name(ChildId, Room, 100, 50) of
        {ok, NewRoom} ->
            History = sql_stream_store_actors:command(NewRoom, history),
            Version = sql_stream_store_actors:version(NewRoom),
            true = is_list(History),
            broadcast({rebuilt, wire(History)}, maps:get(clients, State1), none),
            {ok, State1#{room => NewRoom, typing => #{}}, History, Version};
        {error, Reason} ->
            {error, Reason, State1#{room => undefined}}
    end;
crash_room(State) ->
    {error, restarting, State}.

%% Child name only, and only if it is still this pid. Never the lobby id.
%% kill skips the room's terminate, so the name would block the restart.
unregister_child(ChildId, Room) ->
    case global:whereis_name(ChildId) of
        Room ->
            global:unregister_name(ChildId);
        _ ->
            ok
    end.

start_lobby(#{store := Store, cursor := Cursor, id := Id} = State) ->
    case sql_stream_store_actors:start_link(#{
        store => Store,
        cursor => Cursor,
        id => Id,
        module => chat_lobby
    }) of
        {ok, Lobby} when is_pid(Lobby) ->
            with_lobby(State, Lobby);
        {already_started, Lobby} when is_pid(Lobby) ->
            with_lobby(State, Lobby);
        {error, {already_started, Lobby}} when is_pid(Lobby) ->
            with_lobby(State, Lobby);
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, Other}
    end.

%% init's {stop, Reason} does not run terminate. Stop the lobby here so
%% its terminate unregisters the name. Do not kill it.
with_lobby(State, Lobby) ->
    try room_of(State, Lobby) of
        {ok, Room} ->
            {ok, State#{lobby => Lobby, room => Room}};
        {error, Reason} ->
            stop_lobby(Lobby),
            {error, Reason}
    catch
        Class:Reason ->
            stop_lobby(Lobby),
            {error, {Class, Reason}}
    end.

room_of(#{id := Id}, Lobby) ->
    ChildId = child_id(Id),
    case ensure_child(Lobby, ChildId) of
        ok ->
            wait_name(ChildId, undefined, 20, 50);
        {error, Reason} ->
            {error, Reason}
    end.

%% A later start already opened this child during supervisor init.
%% already_open writes nothing, so do not open again.
ensure_child(Lobby, ChildId) ->
    case maps:get(ChildId, sql_stream_store_actors:directory(Lobby), #{}) of
        #{status := open} ->
            ok;
        _ ->
            open_child_once(Lobby, ChildId)
    end.

open_child_once(Lobby, ChildId) ->
    case sql_stream_store_actors:open_child(Lobby, ChildId, chat_room, #{}) of
        ok ->
            ok;
        {error, already_open} ->
            ok;
        {error, Reason} ->
            {error, Reason};
        Other ->
            {error, Other}
    end.

child_id(Id) ->
    <<Id/binary, "/room">>.

wait_name(ChildId, NotPid, Left, Ms) when Left > 0 ->
    case live_other(ChildId, NotPid) of
        {ok, Pid} ->
            {ok, Pid};
        false when Left =:= 1 ->
            {error, room_down};
        false ->
            timer:sleep(Ms),
            wait_name(ChildId, NotPid, Left - 1, Ms)
    end;
wait_name(_ChildId, _NotPid, _Left, _Ms) ->
    {error, room_down}.

live_other(ChildId, NotPid) ->
    case global:whereis_name(ChildId) of
        Pid when is_pid(Pid), Pid =/= NotPid ->
            case is_process_alive(Pid) of
                true ->
                    {ok, Pid};
                false ->
                    false
            end;
        _ ->
            false
    end.

%% Shutdown so runtime terminate unregisters the name. Do not append
%% <<"closed">>. Do not kill the room first: the tree would restart it.
stop_lobby(Lobby) when is_pid(Lobby) ->
    case is_process_alive(Lobby) of
        false ->
            ok;
        true ->
            try gen_server:stop(Lobby, normal, infinity) of
                _ ->
                    ok
            catch
                _:_ ->
                    ok
            end
    end;
stop_lobby(_) ->
    ok.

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
    [wire_one(Event) || Event <- History].

wire_one({said, From, Text}) ->
    {msg, From, Text};
wire_one({joined, Name}) ->
    {joined, Name};
wire_one({left, Name}) ->
    {left, Name};
wire_one({typing, Name}) ->
    {typing, Name};
wire_one({idle, Name}) ->
    {idle, Name}.

command_room(#{room := Room}, Command) when is_pid(Room) ->
    sql_stream_store_actors:command(Room, Command);
command_room(_, _Command) ->
    {error, restarting}.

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

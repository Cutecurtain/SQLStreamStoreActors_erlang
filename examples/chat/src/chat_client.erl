%%%-------------------------------------------------------------------
%% @doc Terminal client. Join with any name. History arrives first.
%%
%% A terminal is put in raw mode so the first keystroke can say
%% "is typing" before enter. Ctrl-C or Ctrl-D quits. If the server
%% process is gone, this waits and joins again. The history is the handler.
%% @end
%%%-------------------------------------------------------------------

-module(chat_client).

-export([start/1]).

%% Atoms the server puts on the wire. `binary_to_term(Bin, [safe])`
%% refuses an atom this module has not already created.
tags() ->
    [
        welcome, msg, said, typing, idle, joined, left, rebuilt, error,
        taken, bad_name, bad_text, not_joined, restarting, bad_request,
        join, say, quit
    ].

start(Name0) when is_list(Name0) ->
    _ = tags(),
    case unicode:characters_to_binary(Name0) of
        Name when is_binary(Name) ->
            run(Name);
        _ ->
            io:format("bad name~n"),
            halt(1)
    end.

run(Name) ->
    case tty() of
        {ok, Old} ->
            %% The raw port takes fd 0 from prim_tty. That reports an error
            %% and then works. Drop the default handler so the report does
            %% not land in the middle of the prompt.
            _ = logger:remove_handler(default),
            os:cmd("stty -echo raw"),
            Result = try session(Name, raw) catch Class:Reason:Stack -> {crash, Class, Reason, Stack} end,
            restore(Old),
            finish(Result);
        false ->
            io:format("not a terminal. typing status is off.~n"),
            finish(session(Name, line))
    end.

finish(quit) ->
    halt(0);
finish({error, Reason}) ->
    io:format("~ts~n", [reason(Reason)]),
    halt(1);
finish({crash, Class, Reason, Stack}) ->
    io:format("~p:~p~n~p~n", [Class, Reason, Stack]),
    halt(1).

restore(Old) ->
    os:cmd("stty " ++ Old).

tty() ->
    case string:trim(os:cmd("stty -g < /dev/tty 2>/dev/null")) of
        "" ->
            false;
        Old ->
            {ok, Old}
    end.

session(Name, Mode) ->
    case connect(Name) of
        {ok, Sock, History, Present, Typing} ->
            print_history(History),
            print_present(Present, Typing),
            State = #{
                sock => Sock,
                name => Name,
                buf => <<>>,
                announced => false,
                timer => undefined,
                esc => none,
                pending => <<>>,
                mode => Mode,
                typing => sets:from_list(Typing)
            },
            State1 = arm_input(State),
            redraw(State1),
            case loop(State1) of
                quit ->
                    quit;
                down ->
                    io:format("~nserver down. waiting~n"),
                    wait_and_join(Name, Mode)
            end;
        {error, taken} ->
            {error, taken};
        {error, bad_name} ->
            {error, bad_name};
        {error, _Reason} ->
            io:format("waiting for 127.0.0.1:~b~n", [chat:port()]),
            timer:sleep(1000),
            session(Name, Mode)
    end.

wait_and_join(Name, Mode) ->
    timer:sleep(1000),
    session(Name, Mode).

connect(Name) ->
    case gen_tcp:connect({127, 0, 0, 1}, chat:port(), [
        binary, {packet, 4}, {active, false}, {nodelay, true}
    ], 1000) of
        {ok, Sock} ->
            ok = gen_tcp:send(Sock, term_to_binary({join, Name})),
            case gen_tcp:recv(Sock, 0, 5000) of
                {ok, Bin} ->
                    case binary_to_term(Bin, [safe]) of
                        {welcome, History, Present, Typing} ->
                            inet:setopts(Sock, [{active, once}]),
                            {ok, Sock, History, Present, Typing};
                        {error, Reason} ->
                            gen_tcp:close(Sock),
                            {error, Reason}
                    end;
                {error, Reason} ->
                    gen_tcp:close(Sock),
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

arm_input(#{mode := raw} = State) ->
    Port = open_port({fd, 0, 1}, [in, binary, eof, stream]),
    State#{input => Port};
arm_input(#{mode := line, name := Name} = State) ->
    Parent = self(),
    Pid = spawn_link(fun() -> line_reader(Parent, Name) end),
    State#{input => Pid}.

line_reader(Parent, Name) ->
    case io:get_line(io_lib:format("~ts> ", [Name])) of
        eof ->
            Parent ! {line, quit};
        {error, _} ->
            Parent ! {line, quit};
        Line ->
            Text = case unicode:characters_to_binary(string:trim(Line)) of
                Bin when is_binary(Bin) -> Bin;
                _ -> <<>>
            end,
            Parent ! {line, Text},
            line_reader(Parent, Name)
    end.

loop(State) ->
    receive
        {Input, {data, Bin}} when is_port(Input), is_binary(Bin) ->
            case keys(State, Bin) of
                quit ->
                    quit;
                State1 ->
                    loop(State1)
            end;
        {Input, eof} when is_port(Input) ->
            quit(State);
        {line, quit} ->
            quit(State);
        {line, <<"/quit">>} ->
            quit(State);
        {line, Text} ->
            say(State, Text),
            loop(State);
        {tcp, Sock, Bin} ->
            inet:setopts(Sock, [{active, once}]),
            case binary_to_term(Bin, [safe]) of
                Term ->
                    loop(incoming(State, Term))
            end;
        {tcp_closed, _Sock} ->
            down;
        {tcp_error, _Sock, _} ->
            down;
        typing_pause ->
            loop(pause(State))
    end.

keys(quit, _Rest) ->
    quit;
keys(State, <<>>) ->
    State;
keys(State, <<Byte, Rest/binary>>) ->
    keys(key(State, Byte), Rest).

key(#{esc := csi} = State, Byte) when Byte >= 64, Byte < 128 ->
    State#{esc => none};
key(#{esc := csi} = State, _Byte) ->
    State;
key(#{esc := esc} = State, $[) ->
    State#{esc => csi};
key(#{esc := esc} = State, _Byte) ->
    State#{esc => none};
key(State, 27) ->
    State#{esc => esc};
key(State, 3) ->
    quit(State);
key(State, 4) ->
    quit(State);
key(State, Byte) when Byte =:= 8; Byte =:= 127 ->
    edited(State, backspace(maps:get(buf, State)));
key(State, Byte) when Byte =:= 10; Byte =:= 13 ->
    submit(State);
key(#{pending := Pending} = State, Byte) when Byte >= 128; Pending =/= <<>> ->
    Acc = <<Pending/binary, Byte>>,
    case unicode:characters_to_binary(Acc, utf8, utf8) of
        Acc ->
            edited(State#{pending => <<>>}, <<(maps:get(buf, State))/binary, Acc/binary>>);
        {incomplete, _, _} ->
            State#{pending => Acc};
        _ ->
            State#{pending => <<>>}
    end;
key(State, Byte) when Byte >= 32, Byte < 127 ->
    edited(State, <<(maps:get(buf, State))/binary, Byte>>);
key(State, _Byte) ->
    State.

edited(State, Buf) ->
    State1 = announce(State#{buf => Buf}),
    redraw(State1),
    State1.

announce(#{buf := <<>>, announced := true} = State) ->
    send(State, idle),
    cancel_timer(State#{announced => false});
announce(#{buf := <<>>} = State) ->
    State;
announce(#{announced := false} = State) ->
    send(State, typing),
    schedule(State#{announced => true});
announce(State) ->
    schedule(State).

trim_bin(Bin) ->
    case string:trim(Bin) of
        Trim when is_binary(Trim) ->
            Trim;
        Trim ->
            unicode:characters_to_binary(Trim)
    end.

backspace(<<>>) ->
    <<>>;
backspace(Buf) ->
    case unicode:characters_to_list(Buf, utf8) of
        List when is_list(List), List =/= [] ->
            unicode:characters_to_binary(lists:droplast(List), unicode, utf8);
        _ ->
            <<>>
    end.

submit(#{buf := Buf} = State) ->
    Text = trim_bin(Buf),
    State1 = cancel_timer(State#{buf => <<>>, announced => false, pending => <<>>}),
    case Text of
        <<>> ->
            redraw(State1),
            State1;
        <<"/quit">> ->
            quit(State1);
        _ ->
            send(State1, {say, Text}),
            redraw(State1),
            State1
    end.

pause(#{announced := true, buf := Buf} = State) when Buf =/= <<>> ->
    send(State, idle),
    redraw(State#{announced => false, timer => undefined});
pause(State) ->
    State#{timer => undefined}.

schedule(State) ->
    State1 = cancel_timer(State),
    Ref = erlang:send_after(2000, self(), typing_pause),
    State1#{timer => Ref}.

cancel_timer(#{timer := Ref} = State) when is_reference(Ref) ->
    _ = erlang:cancel_timer(Ref),
    receive
        typing_pause -> ok
    after 0 -> ok
    end,
    State#{timer => undefined};
cancel_timer(State) ->
    State.

incoming(State, {said, From, Text}) ->
    note(State, io_lib:format("[~ts] ~ts", [From, Text]));
incoming(State, {typing, Name}) ->
    note(remember(State, Name), io_lib:format("~ts is typing", [Name]));
incoming(State, {idle, Name}) ->
    note(forget(State, Name), io_lib:format("~ts stopped typing", [Name]));
incoming(State, {joined, Name}) ->
    note(State, io_lib:format("~ts joined", [Name]));
incoming(State, {left, Name}) ->
    note(forget(State, Name), io_lib:format("~ts left", [Name]));
incoming(State, {rebuilt, History}) ->
    io:format("~n--- rebuilt from the stream (~b) ---~n", [length(History)]),
    print_history(History),
    io:format("---~n"),
    redraw(State#{typing => sets:new()});
incoming(State, {error, Reason}) ->
    note(State, reason(Reason));
incoming(State, _Other) ->
    State.

remember(#{typing := Set} = State, Name) ->
    State#{typing => sets:add_element(Name, Set)}.

forget(#{typing := Set} = State, Name) ->
    State#{typing => sets:del_element(Name, Set)}.

note(State, Text) ->
    io:format("~n~ts~n", [Text]),
    redraw(State),
    State.

redraw(#{mode := line}) ->
    ok;
redraw(#{name := Name, buf := Buf}) ->
    io:put_chars(["\r\e[K", Name, "> ", Buf]),
    ok.

print_history([]) ->
    io:format("(no messages yet)~n");
print_history(History) ->
    io:format("--- history (~b) ---~n", [length(History)]),
    lists:foreach(fun print_line/1, History),
    io:format("---~n").

print_line({msg, From, Text}) ->
    io:format("[~ts] ~ts~n", [From, Text]);
print_line({joined, Name}) ->
    io:format("~ts joined~n", [Name]);
print_line({left, Name}) ->
    io:format("~ts left~n", [Name]);
print_line({typing, Name}) ->
    io:format("~ts is typing~n", [Name]);
print_line({idle, Name}) ->
    io:format("~ts stopped typing~n", [Name]);
print_line(Other) ->
    io:format("~p~n", [Other]).

print_present(Present, Typing) ->
    io:format("online: ~ts~n", [names(Present)]),
    lists:foreach(fun(Name) ->
        io:format("~ts is typing~n", [Name])
    end, Typing).

names([]) ->
    "(nobody else)";
names(Names) ->
    iolist_to_binary(lists:join(", ", Names)).

say(State, <<>>) ->
    State;
say(State, Text) ->
    send(State, {say, Text}).

send(#{sock := Sock}, Term) ->
    _ = gen_tcp:send(Sock, term_to_binary(Term)),
    ok.

quit(State) ->
    _ = cancel_timer(State),
    _ = try send(State, quit) catch _:_ -> ok end,
    quit.

reason(taken) -> "name taken";
reason(bad_name) -> "bad name";
reason(bad_text) -> "bad message";
reason(not_joined) -> "not joined";
reason(restarting) -> "room is restarting";
reason(bad_request) -> "bad request";
reason(Reason) -> io_lib:format("~p", [Reason]).

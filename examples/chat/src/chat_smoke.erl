%%%-------------------------------------------------------------------
%% @doc Scripted clients. No terminal.
%%
%% Says a line, sends typing, kills the room actor, and checks the fold.
%% Then starts a new hub on the same store. The new process was not given
%% the history. It reads it from the stream. Typing is not in that fold.
%% @end
%%%-------------------------------------------------------------------

-module(chat_smoke).

-export([run/2]).

run(Dialect, Mode) ->
    io:format("~s ~s~n", [Dialect, Mode]),
    case chat_store:start(Dialect, Mode) of
        {ok, World} ->
            try
                check(World),
                ok
            after
                chat_store:stop(World)
            end;
        {error, Reason} ->
            {error, Reason}
    end.

check(#{store := Store, cursor := Cursor}) ->
    {ok, Hub} = chat_hub:start_link(Store, Cursor, #{
        port => 0,
        id => <<"smoke">>,
        quiet => true
    }),
    try
        Port = chat_hub:port(Hub),
        Token = integer_to_binary(erlang:unique_integer([positive])),
        Text = <<"smoke ", Token/binary>>,
        {ok, Alice} = join(Port, <<"alice">>),
        {ok, Bob, _BobHistory, [<<"alice">>], []} = join_full(Port, <<"bob">>),
        {joined, <<"bob">>} = recv(Alice),
        ok = send(Alice, {say, Text}),
        {said, <<"alice">>, Text} = recv(Alice),
        {said, <<"alice">>, Text} = recv(Bob),
        ok = send(Alice, typing),
        {typing, <<"alice">>} = recv(Bob),
        timeout = recv(Alice, 300),
        {ok, History, Version} = chat_hub:crash(Hub),
        true = lists:member({<<"alice">>, Text}, History),
        true = Version > length(History),
        {rebuilt, Wire} = recv(Alice),
        {rebuilt, Wire} = recv(Bob),
        true = lists:member({msg, <<"alice">>, Text}, Wire),
        false = lists:any(fun
            ({msg, _, <<"typing">>}) -> true;
            (_) -> false
        end, Wire),
        io:format("folded ~b message(s), stream version ~b~n", [length(History), Version]),
        ok = chat_hub:stop(Hub),
        {ok, Hub2} = chat_hub:start_link(Store, Cursor, #{
            port => 0,
            id => <<"smoke">>,
            quiet => true
        }),
        try
            Port2 = chat_hub:port(Hub2),
            {ok, _Alice2, Again, _Present, _Typing} = join_full(Port2, <<"alice">>),
            true = lists:member({msg, <<"alice">>, Text}, Again),
            io:format("new process folded the same line~n")
        after
            chat_hub:stop(Hub2)
        end
    after
        ignore_stop(Hub)
    end.

ignore_stop(Pid) ->
    try chat_hub:stop(Pid) of
        _ -> ok
    catch
        _:_ -> ok
    end.

join(Port, Name) ->
    {ok, Sock, _History, _Present, _Typing} = join_full(Port, Name),
    {ok, Sock}.

join_full(Port, Name) ->
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [
        binary, {packet, 4}, {active, false}, {nodelay, true}
    ], 5000),
    ok = gen_tcp:send(Sock, term_to_binary({join, Name})),
    case recv(Sock) of
        {welcome, History, Present, Typing} ->
            {ok, Sock, History, Present, Typing};
        Other ->
            error({join, Other})
    end.

send(Sock, Term) ->
    gen_tcp:send(Sock, term_to_binary(Term)).

recv(Sock) ->
    recv(Sock, 10000).

recv(Sock, Timeout) ->
    case gen_tcp:recv(Sock, 0, Timeout) of
        {ok, Bin} ->
            binary_to_term(Bin, [safe]);
        {error, timeout} ->
            timeout;
        {error, Reason} ->
            error({recv, Reason})
    end.

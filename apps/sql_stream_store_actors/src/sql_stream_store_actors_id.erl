%%%-------------------------------------------------------------------
%% @doc Actor id checks. Rejected before any append.
%%
%% The id is `id_original`. It does not start with `$` or `error:`.
%% It is utf8.
%%
%% The column is `NVARCHAR(1000)`. SQL Server indexes `IdOriginal`
%% and `IdInternal`. `NVARCHAR` is two bytes a character, and that
%% nonclustered key cannot exceed 1700 bytes. `IdInternal` is 4.
%% That leaves 848 characters. `<<"error:", Id>>` is the error
%% stream id, so the actor id stops at 841. Filling the column
%% does not fit the index. Do not change the store to make 1000 fit.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_id).

-export([validate/1, error_id/1]).

-define(MAX, 841).

-spec validate(term()) -> ok | {error, bad_id}.
validate(Id) when is_binary(Id) ->
    case byte_size(Id) =< ?MAX andalso utf8(Id) andalso not reserved(Id) of
        true ->
            ok;
        false ->
            {error, bad_id}
    end;
validate(_) ->
    {error, bad_id}.

-spec error_id(binary()) -> binary().
error_id(Id) when is_binary(Id) ->
    <<"error:", Id/binary>>.

reserved(<<$$, _/binary>>) ->
    true;
reserved(<<"error:", _/binary>>) ->
    true;
reserved(_) ->
    false.

utf8(Id) ->
    case unicode:characters_to_binary(Id, utf8, utf8) of
        Id ->
            true;
        _ ->
            false
    end.

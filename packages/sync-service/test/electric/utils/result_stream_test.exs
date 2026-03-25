defmodule Electric.Utils.ResultStreamTest do
  use ExUnit.Case, async: true

  alias Electric.Utils.ResultStream

  describe "to_list/1" do
    test "returns {:ok, []} for empty enumerable" do
      assert {:ok, []} = ResultStream.to_list([])
    end

    test "collects all ok values" do
      assert {:ok, [1, 2, 3]} = ResultStream.to_list([{:ok, 1}, {:ok, 2}, {:ok, 3}])
    end

    test "returns single ok value" do
      assert {:ok, [:a]} = ResultStream.to_list([{:ok, :a}])
    end

    test "returns error at start" do
      assert {:error, :boom} = ResultStream.to_list([{:error, :boom}, {:ok, 1}, {:ok, 2}])
    end

    test "returns error in middle" do
      assert {:error, :boom} = ResultStream.to_list([{:ok, 1}, {:error, :boom}, {:ok, 3}])
    end

    test "returns first error when multiple exist" do
      assert {:error, :first} =
               ResultStream.to_list([{:ok, 1}, {:error, :first}, {:error, :second}])
    end

    test "returns single error" do
      assert {:error, :only} = ResultStream.to_list([{:error, :only}])
    end

    test "works with streams" do
      stream = Stream.map(1..3, &{:ok, &1})
      assert {:ok, [1, 2, 3]} = ResultStream.to_list(stream)
    end

    test "short-circuits on error (does not consume rest of stream)" do
      test_pid = self()

      stream =
        Stream.map([{:ok, 1}, {:error, :stop}, {:ok, 3}], fn item ->
          send(test_pid, {:visited, item})
          item
        end)

      assert {:error, :stop} = ResultStream.to_list(stream)

      assert_received {:visited, {:ok, 1}}
      assert_received {:visited, {:error, :stop}}
      refute_received {:visited, {:ok, 3}}
    end
  end

  describe "flat_map/2" do
    test "maps and flattens ok values" do
      result =
        [{:ok, 1}, {:ok, 2}, {:ok, 3}]
        |> ResultStream.flat_map(&[&1, &1 * 10])
        |> ResultStream.to_list()

      assert {:ok, [1, 10, 2, 20, 3, 30]} = result
    end

    test "handles fun returning empty list" do
      result =
        [{:ok, 1}, {:ok, 2}, {:ok, 3}]
        |> ResultStream.flat_map(fn
          2 -> []
          x -> [x]
        end)
        |> ResultStream.to_list()

      assert {:ok, [1, 3]} = result
    end

    test "passes through error and halts" do
      result =
        [{:ok, 1}, {:error, :boom}, {:ok, 3}]
        |> ResultStream.flat_map(&[&1])
        |> ResultStream.to_list()

      assert {:error, :boom} = result
    end

    test "does not call fun after error" do
      test_pid = self()

      [{:ok, 1}, {:error, :stop}, {:ok, 3}]
      |> ResultStream.flat_map(fn value ->
        send(test_pid, {:mapped, value})
        [value]
      end)
      |> ResultStream.to_list()

      assert_received {:mapped, 1}
      refute_received {:mapped, 3}
    end

    test "works with empty input" do
      assert {:ok, []} =
               []
               |> ResultStream.flat_map(&[&1])
               |> ResultStream.to_list()
    end

    test "error at start skips all mapping" do
      test_pid = self()

      [{:error, :immediate}]
      |> ResultStream.flat_map(fn value ->
        send(test_pid, {:mapped, value})
        [value]
      end)
      |> ResultStream.to_list()

      refute_received {:mapped, _}
    end
  end

  describe "composition" do
    test "flat_map pipelines compose" do
      result =
        [{:ok, 1}, {:ok, 2}]
        |> ResultStream.flat_map(&[&1 * 2])
        |> ResultStream.flat_map(&[&1, &1 + 1])
        |> ResultStream.to_list()

      assert {:ok, [2, 3, 4, 5]} = result
    end

    test "error propagates through chained flat_maps" do
      result =
        [{:ok, 1}, {:error, :mid}, {:ok, 3}]
        |> ResultStream.flat_map(&[&1])
        |> ResultStream.flat_map(&[&1 * 10])
        |> ResultStream.to_list()

      assert {:error, :mid} = result
    end

    test "works with Stream.map feeding into flat_map" do
      result =
        [1, 2, 3]
        |> Stream.map(fn
          2 -> {:error, :bad}
          n -> {:ok, n}
        end)
        |> ResultStream.flat_map(&[&1 * 10])
        |> ResultStream.to_list()

      assert {:error, :bad} = result
    end
  end
end

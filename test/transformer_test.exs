# SPDX-FileCopyrightText: 2022 spark contributors <https://github.com/ash-project/spark/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule TransfomerTest do
  use ExUnit.Case

  describe "await_tasks/1" do
    test "handles non-Task items from Kernel.ParallelCompiler.pmap (Elixir 1.20 compat)" do
      # do_async_compile/1 returns the raw Kernel.ParallelCompiler.pmap result
      # (not a %Task{}) when called inside a parallel compiler context.
      # Elixir 1.20 tightened Task.await_many/2 to require %Task{} structs,
      # so non-task items must be filtered before awaiting.
      pmap_result = [{:module, :some_module, <<>>, nil}]
      dsl = %{persist: %{spark_compile_tasks: [pmap_result]}}

      assert %{persist: %{}} = Spark.Dsl.Extension.await_tasks(dsl)
    end

    test "awaits actual Task structs" do
      task = Task.async(fn -> :compiled end)
      dsl = %{persist: %{spark_compile_tasks: [task]}}

      assert %{persist: %{}} = Spark.Dsl.Extension.await_tasks(dsl)
    end

    test "handles a mix of Task structs and non-Task items" do
      task = Task.async(fn -> :compiled end)
      pmap_result = [{:module, :some_module, <<>>, nil}]
      dsl = %{persist: %{spark_compile_tasks: [task, pmap_result]}}

      assert %{persist: %{}} = Spark.Dsl.Extension.await_tasks(dsl)
    end

    test "handles empty task list" do
      dsl = %{persist: %{spark_compile_tasks: []}}
      assert %{persist: %{}} = Spark.Dsl.Extension.await_tasks(dsl)
    end

    test "handles missing spark_compile_tasks key" do
      dsl = %{persist: %{}}
      assert %{persist: %{}} = Spark.Dsl.Extension.await_tasks(dsl)
    end
  end

  test "build_entity respects auto_set_fields" do
    defmodule Entity do
      defstruct [:set_automatically, :set_manually, :__identifier__, :__spark_metadata__]
    end

    defmodule Dsl do
      @entity %Spark.Dsl.Entity{
        name: :entity,
        target: Entity,
        schema: [
          set_automatically: [
            type: :boolean
          ],
          set_manually: [
            type: :boolean
          ]
        ],
        auto_set_fields: [set_automatically: true]
      }

      @section %Spark.Dsl.Section{
        name: :section,
        entities: [
          @entity
        ]
      }

      use Spark.Dsl.Extension, sections: [@section]
      use Spark.Dsl, default_extensions: [extensions: Dsl]
    end

    {:ok, entity} = Spark.Dsl.Transformer.build_entity(Dsl, [:section], :entity, [])

    assert entity.set_automatically == true
    assert entity.set_manually == nil
  end
end

// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "exec/project_node.h"

#include "exec/empty_set_node.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "testutil/assert.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

TEST(ProjectNodeTest, RuntimeFiltersOnlyFollowChildSlots) {
    RuntimeState state{TQueryGlobals()};
    auto* pool = state.obj_pool();
    TDescriptorTableBuilder builder;
    auto slot = TSlotDescriptorBuilder().type(TYPE_DOUBLE).nullable(true).build();
    TTupleDescriptorBuilder().add_slot(slot).build(&builder);
    TTupleDescriptorBuilder()
            .add_slot(slot)
            .add_slot(slot)
            .add_slot(slot)
            .add_slot(TSlotDescriptorBuilder().type(TYPE_DOUBLE).is_materialized(false).build())
            .build(&builder);
    TTupleDescriptorBuilder().add_slot(slot).add_slot(slot).add_slot(slot).build(&builder);
    DescriptorTbl* descriptors = nullptr;
    ASSERT_OK(DescriptorTbl::create(&state, pool, builder.desc_tbl(), &descriptors, 4096));
    state.set_desc_tbl(descriptors);

    TPlanNode input;
    input.__set_node_type(TPlanNodeType::EMPTY_SET_NODE);
    input.__set_row_tuples({0});
    EmptySetNode child(pool, input, *descriptors);

    auto ref = [](TupleId tuple_id, SlotId slot_id) {
        auto expr = ExprsTestHelper::create_column_ref_t_expr<TYPE_DOUBLE>(slot_id, true);
        expr.nodes[0].slot_ref.__set_tuple_id(tuple_id);
        return expr;
    };
    TExpr random;
    auto& call = random.nodes.emplace_back();
    call.__set_node_type(TExprNodeType::FUNCTION_CALL);
    call.__set_type(TypeDescriptor(TYPE_DOUBLE).to_thrift());
    TFunction fn;
    fn.name.function_name = "rand";
    fn.__set_fid(10300);
    call.__set_fn(fn);

    TPlanNode plan;
    plan.__set_node_id(1);
    plan.__set_node_type(TPlanNodeType::PROJECT_NODE);
    plan.__set_row_tuples({1});
    // Slot 1 aliases the input. Slot 2 computes rand() and slot 3 reads project-local slot 4.
    plan.project_node.__set_slot_map({{1, ref(0, 0)}, {2, random}, {3, ref(1, 4)}});
    plan.project_node.__set_common_slot_map({{4, random}});
    ProjectNode project(pool, plan, *descriptors);
    project.set_children({&child});
    ASSERT_OK(project.init(plan, &state));

    // A second project relays all three slots, including the two the lower project cannot forward.
    TPlanNode aliases;
    aliases.__set_node_id(2);
    aliases.__set_node_type(TPlanNodeType::PROJECT_NODE);
    aliases.__set_row_tuples({2});
    aliases.project_node.__set_slot_map({{5, ref(1, 1)}, {6, ref(1, 2)}, {7, ref(1, 3)}});
    ProjectNode upper(pool, aliases, *descriptors);
    upper.set_children({&project});
    ASSERT_OK(upper.init(aliases, &state));

    auto check = [&](ProjectNode& target, RuntimeFilterProbeCollector& source, int base, int slot_offset) {
        for (SlotId id : {1, 2, 3}) {
            TRuntimeFilterDescription desc;
            desc.__set_filter_id(base + id);
            desc.__set_build_plan_node_id(base + id + 10);
            desc.__set_has_remote_targets(false);
            desc.__set_build_join_mode(TRuntimeFilterBuildJoinMode::BROADCAST);
            desc.__set_plan_node_id_to_target_expr({{target.id(), ref(target.get_tuple_ids()[0], slot_offset + id)}});
            auto* probe = pool->add(new RuntimeFilterProbeDescriptor());
            ASSERT_OK(probe->init(pool, desc, target.id(), &state));
            source.add_descriptor(probe);
        }
        target.push_down_join_runtime_filter(&state, &source);
        SlotId actual;
        ASSERT_EQ(2, source.size());
        for (SlotId id : {2, 3}) {
            ASSERT_TRUE(source.descriptors().at(base + id)->is_probe_slot_ref(&actual));
            EXPECT_EQ(slot_offset + id, actual);
        }
        ASSERT_TRUE(child.runtime_filter_collector().descriptors().at(base + 1)->is_probe_slot_ref(&actual));
        EXPECT_EQ(0, actual);
    };
    RuntimeFilterProbeCollector parent;
    check(project, parent, 0, 0);
    check(project, project.runtime_filter_collector(), 3, 0);
    RuntimeFilterProbeCollector ancestor;
    check(upper, ancestor, 6, 4);
    EXPECT_EQ(3, child.runtime_filter_collector().size());
    EXPECT_EQ((std::set<TPlanNodeId>{11, 17}), project.local_rf_waiting_set());
    EXPECT_EQ(std::set<TPlanNodeId>{17}, upper.local_rf_waiting_set());
    ancestor.close(&state);
    parent.close(&state);
    upper.close(&state);
}

} // namespace starrocks

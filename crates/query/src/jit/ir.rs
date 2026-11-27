use tql_parser::ast::ComparisonOp;

pub type Reg = u16;
pub const MAX_F64_SLOTS: usize = 8;
pub const MAX_BOOL_SLOTS: usize = 8;

#[derive(Debug, Clone)]
pub enum Inst {
    LoadF64 { dst: Reg, slot: u16 },
    LoadBool { dst: Reg, slot: u16 },
    CmpF64Const { dst: Reg, src: Reg, constant: f64, op: ComparisonOp },
    CmpBoolConst { dst: Reg, src: Reg, constant: bool, op: ComparisonOp },
    And { dst: Reg, a: Reg, b: Reg },
    Or  { dst: Reg, a: Reg, b: Reg },
    Not { dst: Reg, a: Reg },
    Return { reg: Reg },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SlotDef {
    F64 { binding: String, property: String },
    Bool { binding: String, property: String },
}

#[derive(Debug, Clone)]
pub struct Program {
    pub insts: Vec<Inst>,
    pub slots: Vec<SlotDef>,
    pub max_reg: u16,
}

impl Program {
    pub fn n_f64_slots(&self) -> usize {
        self.slots.iter().filter(|s| matches!(s, SlotDef::F64 { .. })).count()
    }
    pub fn n_bool_slots(&self) -> usize {
        self.slots.iter().filter(|s| matches!(s, SlotDef::Bool { .. })).count()
    }
}
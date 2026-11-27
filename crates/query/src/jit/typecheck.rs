use super::ir::{Inst, Program, Reg};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ty { F64, Bool }

#[derive(Debug, thiserror::Error)]
pub enum TypeError {
    #[error("register r{reg} used before assignment")]
    Uninitialized { reg: Reg },
    #[error("register r{reg}: expected {expected:?}, got {got:?}")]
    Mismatch { reg: Reg, expected: Ty, got: Ty },
}

pub fn typecheck(program: &Program) -> Result<Vec<Ty>, TypeError> {
    let n = program.max_reg as usize;
    let mut types: Vec<Option<Ty>> = vec![None; n];

    for inst in &program.insts {
        match inst {
            Inst::LoadF64 { dst, .. } => types[*dst as usize] = Some(Ty::F64),
            Inst::LoadBool { dst, .. } => types[*dst as usize] = Some(Ty::Bool),
            Inst::CmpF64Const { dst, src, .. } => {
                expect(&types, *src, Ty::F64)?;
                types[*dst as usize] = Some(Ty::Bool);
            }
            Inst::CmpBoolConst { dst, src, .. } => {
                expect(&types, *src, Ty::Bool)?;
                types[*dst as usize] = Some(Ty::Bool);
            }
            Inst::And { dst, a, b } | Inst::Or { dst, a, b } => {
                expect(&types, *a, Ty::Bool)?;
                expect(&types, *b, Ty::Bool)?;
                types[*dst as usize] = Some(Ty::Bool);
            }
            Inst::Not { dst, a } => {
                expect(&types, *a, Ty::Bool)?;
                types[*dst as usize] = Some(Ty::Bool);
            }
            Inst::Return { reg } => expect(&types, *reg, Ty::Bool)?,
        }
    }
    Ok(types.into_iter().map(|t| t.unwrap_or(Ty::Bool)).collect())
}

fn expect(types: &[Option<Ty>], reg: Reg, expected: Ty) -> Result<(), TypeError> {
    match types[reg as usize] {
        Some(actual) if actual == expected => Ok(()),
        Some(actual) => Err(TypeError::Mismatch { reg, expected, got: actual }),
        None => Err(TypeError::Uninitialized { reg }),
    }
}
use clap::Parser;

#[derive(Parser)]
#[command(name = "reel", version, about, arg_required_else_help = true)]
struct Args {}

fn main() {
    Args::parse();
}

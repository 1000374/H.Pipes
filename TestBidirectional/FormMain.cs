using System;
using System.Windows.Forms;

namespace WindowsFormsApp
{
    public partial class FormMain : Form
    {
        private const string DefaultPipeName = "named_pipe_test_server";

        public FormMain()
        {
            InitializeComponent();
        }

        private void ButtonClient_Click(object sender, EventArgs e)
        {
            var client = new FormClient(DefaultPipeName);
                client.Show(this);
        }

        private void ButtonServer_Click(object sender, EventArgs e)
        {
            var server = new FormServer(DefaultPipeName);
                server.Show(this);
        }
    }
}

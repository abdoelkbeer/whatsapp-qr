const { createClient } = require('@supabase/supabase-js');
const supabaseUrl = 'https://rqcragxnihfktgmajfgz.supabase.co';
const supabaseKey = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InJxY3JhZ3huaWhma3RnbWFqZmd6Iiwicm9sZSI6InNlcnZpY2Vfcm9sZSIsImlhdCI6MTc3MjA2OTA2MiwiZXhwIjoyMDg3NjQ1MDYyfQ.af630fdQESeD6rCqLQrhyCvywufhso-UfdNx2wHmYjY';
const supabase = createClient(supabaseUrl, supabaseKey);

async function check() {
    const { data, error } = await supabase.from('campaigns').select('*').limit(1);
    console.log(JSON.stringify(data));
    console.log(error);
}
check();
